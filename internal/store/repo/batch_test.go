// П12: батчевый апсерт против реального Postgres — 500/500, дубликаты,
// гонка под -race. Real-only (правило 1): никакого pgxmock.
// DoD: 500 → 500; повторно те же → 0; 499 старых + 1 новый → ровно 1;
// два параллельных апсерта одинаковых батчей 500 → суммарно ровно 500;
// время вставки 500 зафиксировано в логе теста.
package repo_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/johnbykov1989/eventpipe/testkit"
)

func setup(t *testing.T) (*repo.Batcher, *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	return repo.NewBatcher(pg.Pool), pg.Pool
}

func events(n int, source string) []repo.Event {
	now := time.Now()
	out := make([]repo.Event, n)
	for i := range out {
		out[i] = repo.Event{
			Source:     source,
			ID:         fmt.Sprintf("ev-%03d", i),
			Type:       "order.created",
			OccurredAt: &now,
			Payload:    []byte(`{"x":1}`),
			Metadata:   map[string]string{"k": "v"},
		}
	}
	return out
}

func countEvents(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	var n int64
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT count(*) FROM events").Scan(&n))
	return n
}

// TestBatch_Upsert500 — 500 событий входят целиком; повтор той же пачки —
// ноль вставок и ноль ошибок (идемпотентность на уровне таблицы).
// Время вставки 500 строк фиксируется в логе с мягким потолком: серьёзный
// регресс (например, потеря батч-запроса в пользу N одиночных) ловится CI.
func TestBatch_Upsert500(t *testing.T) {
	batcher, pool := setup(t)
	ctx := context.Background()

	start := time.Now()
	inserted, err := batcher.UpsertEvents(ctx, events(500, "src-a"))
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, int64(500), inserted)
	require.Equal(t, int64(500), countEvents(t, pool))
	t.Logf("вставка 500 строк одним запросом: %v", elapsed)
	require.Less(t, elapsed, 30*time.Second, "вставка 500 строк подозрительно медленная")

	inserted, err = batcher.UpsertEvents(ctx, events(500, "src-a"))
	require.NoError(t, err, "повторный батч тех же событий не должен падать")
	require.Equal(t, int64(0), inserted)
	require.Equal(t, int64(500), countEvents(t, pool))
}

// TestBatch_MostlyOld — DoD-кейс: 499 старых + 1 новый → ровно 1 новая
// строка, батч при этом не роняется.
func TestBatch_MostlyOld(t *testing.T) {
	batcher, pool := setup(t)
	ctx := context.Background()

	_, err := batcher.UpsertEvents(ctx, events(500, "src-a"))
	require.NoError(t, err)

	mixed := events(500, "src-a")
	mixed[499].ID = "ev-new-001" // единственное новое событие в батче
	inserted, err := batcher.UpsertEvents(ctx, mixed)
	require.NoError(t, err)
	require.Equal(t, int64(1), inserted)
	require.Equal(t, int64(501), countEvents(t, pool))
}

// TestBatch_Duplicates — смешанный батч: 250 дубликатов + 250 новых —
// вставляется ровно 250; тот же id с другим source — это ДРУГОЕ событие.
func TestBatch_Duplicates(t *testing.T) {
	batcher, pool := setup(t)
	ctx := context.Background()

	_, err := batcher.UpsertEvents(ctx, events(500, "src-a"))
	require.NoError(t, err)

	mixed := append(events(250, "src-a"), events(250, "src-a")...)
	// первая половина (ev-000..249) остаётся дубликатом, второй половине
	// присваиваются новые id ev-500..749.
	for i := 250; i < 500; i++ {
		mixed[i].ID = fmt.Sprintf("ev-%03d", i+250)
	}
	inserted, err := batcher.UpsertEvents(ctx, mixed)
	require.NoError(t, err)
	require.Equal(t, int64(250), inserted)
	require.Equal(t, int64(750), countEvents(t, pool))

	sameIDsOtherSource := events(100, "src-b") // те же id ev-000..099, source другой
	inserted, err = batcher.UpsertEvents(ctx, sameIDsOtherSource)
	require.NoError(t, err)
	require.Equal(t, int64(100), inserted)
	require.Equal(t, int64(850), countEvents(t, pool))
}

// TestBatch_ConcurrentRace — два параллельных апсерта ОДНОГО И ТОГО ЖЕ
// батча из 500 событий: суммарно ровно 500 строк, каждая вставлена ровно
// один раз, ни одной ошибки уникальности. ON CONFLICT DO NOTHING делает
// гонку безопасной без внешних блокировок. Прогон обязателен под -race (CI).
func TestBatch_ConcurrentRace(t *testing.T) {
	batcher, pool := setup(t)
	ctx := context.Background()
	batch := events(500, "src-race")

	const writers = 2
	errCh := make(chan error, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := batcher.UpsertEvents(ctx, batch); err != nil {
				errCh <- fmt.Errorf("конкурентный апсерт: %w", err)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	require.Equal(t, int64(500), countEvents(t, pool),
		"при гонке дубликатов каждая строка обязана быть вставлена ровно один раз")
}
