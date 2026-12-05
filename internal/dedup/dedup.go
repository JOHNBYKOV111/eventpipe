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
