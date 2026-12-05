// dedup_filter.go — П17: дедупликация в конвейере consume.
//
// Семантика fail-open (осознанное решение v1, AGENTS.md): Redis —
// оптимизация, а не условие корректности. Недоступный Redis не блокирует
// поток обработки: события уходят в Postgres, дубли ловит уникальный
// индекс (source,id), а деградация видна в метриках. Формулировка:
// «Redis — ускоритель, Postgres — истина».
//
// Риск, который фильтр закрывает компенсацией: acquired-ключ ставится
// ДО записи в БД. Если запись батча упала, а ключ остался жив, повторная
// доставка увидела бы duplicate и событие потерялось бы. Поэтому при
// ошибке next-хендлера фильтр DEL'ит все ключи, acquired в этом батче:
// повторная доставка снова пройдёт через дедуп, и событие доедет.
package consume

import (
	"context"
	"errors"
	"fmt"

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
// передаются next, duplicate-события отбрасываются до хранилища,
// ошибки Redis переводят событие в fail-open. next вызывается только
// с непустым батчем.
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

// handle — обработка батча. Ошибки Redis (dial, timeout) и дубликаты
// обрабатываются поэлементно: один битый элемент не роняет батч.
func (f *dedupFilter) handle(ctx context.Context, events []Consumed) error {
	out := make([]Consumed, 0, len(events))
	acquiredKeys := make([]string, 0, len(events))

	for _, ev := range events {
		key := dedupKey(ev)

		acquired, err := f.dedup.Acquire(ctx, key)
		if err != nil {
			// fail-open: Redis недоступен — не блокируем поток. Событие
			// уходит в БД; дубли ловит уникальный индекс (source,id).
			// acquiredKeys не пополняем: компенсация не нужна — ключ не ставился.
			out = append(out, ev)
			if f.m != nil {
				f.m.IncFailOpen()
			}
			continue
		}
		if !acquired {
			// duplicate: событие уже в обработке/обработано в окне TTL —
			// до хранилища не доходит. Если оно потерялось после истечения
			// TTL — его поднимет upsert при повторной доставке.
			if f.m != nil {
				f.m.IncDuplicate()
			}
			continue
		}
		acquiredKeys = append(acquiredKeys, key)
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
		delErrs := make([]error, 0, len(acquiredKeys))
		for _, key := range acquiredKeys {
			if err := f.dedup.Release(dctx, key); err != nil {
				delErrs = append(delErrs, fmt.Errorf("dedup: компенсация DEL %s: %w", key, err))
			}
		}
		if len(delErrs) > 0 {
			// Две ошибки честно: и причина падения, и след (ключ-зомби до TTL).
			return errors.Join(err, errors.Join(delErrs...))
		}
		return err
	}
	return nil
}
