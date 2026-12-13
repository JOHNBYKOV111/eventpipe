// Package dedup — первичная дедупликация событий (П16, П17).
//
// Примитив захвата: Redis SET NX EX. Acquire по ключу события выигрывает
// ровно один наблюдатель: первый вызов ставит ключ с TTL и возвращает
// acquired, остальные до истечения TTL получают duplicate. TTL — защита
// от вечного «уже обработано» после сбоя: ключ умирает, событие можно
// повторно обработать. Функция чистая по состоянию: всё живёт в Redis.
//
// Release — компенсация (П17): acquired-ключ ставится ДО записи в
// хранилище; если запись не состоялась, фильтр снимает ключ, иначе
// повторная доставка получила бы duplicate и событие потерялось бы
// за живым ключом до конца TTL.
//
// Батчевые AcquireBatch/ReleaseBatch — та же семантика на весь батч за
// один roundtrip (Redis Pipeline): N одиночных SetNX превращаются в одну
// поездку по сети. Результат поэлементно совпадает с последовательными
// Acquire: acquired[i] == true ⇔ ключ i был свободен и захвачен.
package dedup

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Dedup — примитив захвата события на Redis SET NX EX.
type Dedup struct {
	rdb *redis.Client
	ttl time.Duration
}

// NewClient — примитив поверх существующего клиента Redis и TTL для
// ключей. Клиент управляется владельцем (testkit/caller): Dedup только
// пользуется. ttl <= 0 — ошибка: без TTL ключ «уже обработано» живёт
// вечно и ломает повторную обработку после сбоя.
func NewClient(rdb *redis.Client, ttl time.Duration) *Dedup {
	return &Dedup{rdb: rdb, ttl: ttl}
}

// ErrInvalidTTL — TTL <= 0: SET NX без EX захватывает навсегда —
// запрещённая семантика для дедупа.
var ErrInvalidTTL = fmt.Errorf("dedup: TTL <= 0 запрещён: SET NX без EX — вечный ключ")

// Acquire — попытка захватить ключ: первый вызов после истечения TTL
// возвращает acquired, повторные до истечения — duplicate. Ошибка Redis
// наружу без маскировки (правило 4): обработчик решает, что делать.
func (d *Dedup) Acquire(ctx context.Context, key string) (acquired bool, err error) {
	if d.ttl <= 0 {
		return false, fmt.Errorf("%w: ttl=%v", ErrInvalidTTL, d.ttl)
	}
	ok, err := d.rdb.SetNX(ctx, key, 1, d.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("dedup: SET NX EX: %w", err)
	}
	return ok, nil
}

// AcquireBatch — батчевый Acquire: весь батч ключей за один roundtrip
// через Pipeline. Семантика поэлементно совпадает с последовательным
// Acquire по каждому ключу: дубликат внутри батча (один и тот же ключ
// дважды) обрабатывается Redis сам — второй SET NX того же ключа в
// пайплайне вернёт false, никакого особого режима не требуется.
// Ошибка Redis наружу без маскировки: батч не считаем обработанным.
func (d *Dedup) AcquireBatch(ctx context.Context, keys []string) ([]bool, error) {
	if d.ttl <= 0 {
		return nil, fmt.Errorf("%w: ttl=%v", ErrInvalidTTL, d.ttl)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	pipe := d.rdb.Pipeline()
	cmds := make([]*redis.BoolCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.SetNX(ctx, k, 1, d.ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("dedup: SET NX EX batch: %w", err)
	}
	res := make([]bool, len(keys))
	for i, c := range cmds {
		ok, err := c.Result()
		if err != nil {
			return nil, fmt.Errorf("dedup: SET NX EX batch[%d]: %w", i, err)
		}
		res[i] = ok
	}
	return res, nil
}

// Release — компенсация: снять ключ, захваченный Acquire'ом, когда
// запись в хранилище не состоялась (П17). Ошибка Redis наружу без
// маскировки — как в Acquire: звонящий решает, что делать (дедуп-фильтр
// присоединяет её к ошибке обработки). DEL несуществующего ключа — не
// ошибка: семантика «ключ снят» идемпотентна.
func (d *Dedup) Release(ctx context.Context, key string) error {
	if err := d.rdb.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("dedup: DEL %s: %w", key, err)
	}
	return nil
}

// ReleaseBatch — батчевая компенсация: снять все ключи неудавшегося
// батча за один roundtrip. Ошибка Redis наружу без маскировки: фильтр
// присоединяет её к ошибке обработки (след — ключи-зомби до TTL).
// DEL несуществующего ключа ошибкой не является: семантика идемпотентна.
func (d *Dedup) ReleaseBatch(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	pipe := d.rdb.Pipeline()
	for _, k := range keys {
		pipe.Del(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("dedup: DEL batch: %w", err)
	}
	return nil
}
