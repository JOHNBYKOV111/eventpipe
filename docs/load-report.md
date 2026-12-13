# Load Report (П34): RPS, latency, goroutine profile

Этот отчёт фиксирует результаты нагрузочного тестирования `eventpipe`
в соответствии с пунктом **П34 (Load)**.

## DoD (Definition of Done)

| Метрика | Цель | Факт | Статус |
|---|---|---|---|
| RPS (ingest) | ≥ 5 000 | _заполняется после прогона_ | ⏳ |
| p99 ingest latency | ≤ 10 мс | _заполняется после прогона_ | ⏳ |
| p99 end-to-end latency | ≤ 2 с | _заполняется после прогона_ | ⏳ |
| Goroutine leak (10–15 мин soak) | delta ≤ 25 | _заполняется после прогона_ | ⏳ |

> **Как заполнить:** цифры берутся из артефактов прогона, а не из головы:
> - `/tmp/loadgen-result.json` — RPS, p99 ingest, published, elapsed;
> - `/tmp/pprof-summary.json` — goroutines before/after, delta, вердикт;
> - `/tmp/goroutines.csv` → `docs/img/goroutines.png` — график за soak.

Soak-прогон считается **не блокером**: FAIL не валит PR, но требует
issue с разбором (профиль прилагается в артефактах ночника).

## Как воспроизвести

### 1. Поднять зависимости

Поднимаются только зависимости (Kafka, Postgres, Redis) — сервисы
запускаются локально, контейнеров ingestd/consumerd в compose нет.

```bash
docker compose -f deploy/docker/docker-compose.yaml up -d
