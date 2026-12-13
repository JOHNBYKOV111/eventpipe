// dedup_filter.go — П17: дедупликация в конвейере consume.
//
// Семантика fail-open (осознанное решение v1, AGENTS.md): Redis —
// оптимизация, а не условие корректности. Недоступный Redis не блокирует
// поток обработки: события уходят в Postgres, дубли ловит уникальный
// индекс (source,id), а деградация видна в метриках. Формулировка:
// «Redis — ускоритель, Postgres — истина».
//
// Риск, который фильтр закрывает компенсацией: acquired-ключи ставятся
// ДО записи в БД. Если запись батча упала, а ключи остались живы,
// повторная доставка увидела бы duplicate и события потерялись бы.
// Поэтому при ошибке next-хендлера фильтр DEL'ит все ключи, acquired
// в этом батче: повторная доставка снова пройдёт через дедуп, и события
// доедут.
//
// Дедуп батчевый (AcquireBatch через Redis Pipeline): один roundtrip
// на батч вместо N одиночных SetNX. Гранулярность fail-open меняется
// с события на батч: недоступный Redis переводит в БД без дедупа весь
// батч сразу — семантика «Redis — ускоритель» не меняется, скорость
// при живом Redis растёт кратно.
package consume

import (
	"context"
	"errors"

	"github.com/johnbykov1989/eventpipe/internal/dedup"
)

// DedupMetrics — шов метрик дедупа (правило 2: расщепление).
// consume не знает внутренностей obs/metrics; реализацию на
// sync/atomic подключает consumerd. nil-реализация — no-op (юнит-тесты).
type DedupMetrics interface {
	IncAcquired()  // ключ захвачен впервые — событие идёт в БД
	IncDuplicate() // повтор по живому ключу — отброшено до БД
	IncFailOpen()  // Redis недоступен — событие идёт в БД без дедупа
}

// dedupFilter — дедуп-фильтр батча перед next-хендлером.
type dedupFilter struct {
	dedup *dedup.Dedup
	next  Handler
	m     DedupMetrics
}

// NewDedupFilter — обёртка Handler с дедупликацией: acquired-события
// передаются next одной пачкой, duplicate-события отбрасываются до
// хранилища, ошибки Redis переводят батч в fail-open. next вызывается
// только с непустым батчем.
func NewDedupFilter(d *dedup.Dedup, m DedupMetrics, next Handler) Handler {
	f := &dedupFilter{dedup: d, next: next, m: m}
	return f.handle
}

// dedupKey — ключ дедупа события. Формат зафиксирован: "<source>/<id>" —
// id не содержит '/', source — ключ партиции (не пустой: poison-ключи
// отфильтрованы до хендлера, П14). Смена формата = миграция живых ключей:
// не менять без осознанной причины.
func dedupKey(c Consumed) string {
	return c.Source + "/" + c.Event.Id
}

// handle — обработка батча. Дедуп одного батча — один roundtrip в Redis.
// Дубликаты отбрасываются поэлементно, ошибки Redis роняют весь батч в
// fail-open: один roundtrip не даёт поэлементной гранулярности ошибок,
// а семантика «Redis — ускоритель» от этого не меняется.
func (f *dedupFilter) handle(ctx context.Context, events []Consumed) error {
	if len(events) == 0 {
		return nil
	}
	keys := make([]string, len(events))
	for i, ev := range events {
		keys[i] = dedupKey(ev)
	}

	results, err := f.dedup.AcquireBatch(ctx, keys)
	if err != nil {
		// fail-open: Redis недоступен — не блокируем поток. Весь батч
		// уходит в БД; дубли ловит уникальный индекс (source,id).
		// acquiredKeys пуст: компенсация не нужна — ключи не ставились.
		if f.m != nil {
			f.m.IncFailOpen()
		}
		return f.next(ctx, events)
	}

	out := make([]Consumed, 0, len(events))
	acquiredKeys := make([]string, 0, len(events))
	for i, ev := range events {
		if !results[i] {
			// duplicate: событие уже в обработке/обработано в окне TTL —
			// до хранилища не доходит. Если оно потерялось после истечения
			// TTL — его поднимет upsert при повторной доставке.
			if f.m != nil {
				f.m.IncDuplicate()
			}
			continue
		}
		acquiredKeys = append(acquiredKeys, keys[i])
		out = append(out, ev)
		if f.m != nil {
			f.m.IncAcquired()
		}
	}

	if len(out) == 0 {
		// весь батч — дубликаты: хранилище не дёргаем.
		return nil
	}

	if err := f.next(ctx, out); err != nil {
		// Компенсация: acquired-ключи ставились ДО записи — без DEL
		// повторная доставка получила бы duplicate и события потерялись.
		// DEL идёт вне отменённого контекста: причина падения next может
		// быть именно в отмене ctx, а ключи должны умереть в любом случае.
		dctx := context.WithoutCancel(ctx)
		if delErr := f.dedup.ReleaseBatch(dctx, acquiredKeys); delErr != nil {
			// Две ошибки честно: и причина падения, и след (ключи-зомби до TTL).
			return errors.Join(err, delErr)
		}
		return err
	}
	return nil
}
