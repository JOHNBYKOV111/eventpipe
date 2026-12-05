#!/usr/bin/env bash
# kill_redis.sh — П17: реальный kill/restore Redis для локального
# воспроизведения деградации дедупа (docker-стенд).
#
# В CI из тестов docker недоступен — там отказ воспроизводит
# testkit/redis_proxy.go (Kill/Reopen туннеля). Этот скрипт — локальный
# аналог: останавливает контейнер Redis (настоящая смерть процесса),
# дожидается фактической недоступности порта (polling с дедлайном,
# правило 6), затем поднимает его обратно и ждёт реального ответа
# redis-cli ping.
#
# Использование:
#   scripts/chaos/kill_redis.sh kill    # только уронить
#   scripts/chaos/kill_redis.sh restore # только поднять и дождаться
#   scripts/chaos/kill_redis.sh cycle   # kill + restore (полный цикл)
#
# Переменные окружения:
#   REDIS_CONTAINER — имя контейнера (дефолт eventpipe-redis)
#   REDIS_PORT      — хост-порт Redis для проверки доступности
#                     (дефолт 56379 — дев-дефолт EVENTPIPE_REDIS_ADDR)
#   REDIS_DOWN_DEADLINE — дедлайн ожидания падения/подъёма (сек, дефолт 30)

set -euo pipefail

REDIS_CONTAINER="${REDIS_CONTAINER:-eventpipe-redis}"
REDIS_PORT="${REDIS_PORT:-56379}"
REDIS_DOWN_DEADLINE="${REDIS_DOWN_DEADLINE:-30}"
DEADLINE=$((REDIS_DOWN_DEADLINE))

die() { echo "kill_redis.sh: $*" >&2; exit 1; }

require_container() {
  docker inspect "$REDIS_CONTAINER" >/dev/null 2>&1 \
    || die "контейнер $REDIS_CONTAINER не найден; подними через deploy/docker или задай REDIS_CONTAINER"
}

# port_down — порт реально не принимает соединения (не пауза, а проверка).
port_down() {
  ! (echo > /dev/tcp/127.0.0.1/"$REDIS_PORT") 2>/dev/null
}

# redis_ready — redis-cli ping отвечает PONG внутри контейнера.
redis_ready() {
  [ "$(docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null)" = "PONG" ]
}

# wait_for — polling условия до дедлайна с шагом 200ms.
wait_for() {
  local what="$1" deadline=$((DEADLINE * 5)) waited=0 # шаг 200ms → deadline*5
  while ! "$@" >/dev/null 2>&1; do
    if [ "$waited" -ge "$deadline" ]; then
      die "не дождались: $what за $((deadline / 5))s"
    fi
    sleep 0.2
    waited=$((waited + 1))
  done
}

do_kill() {
  require_container
  echo "kill_redis.sh: docker stop $REDIS_CONTAINER"
  docker stop "$REDIS_CONTAINER" >/dev/null
  wait_for port_down "порт $REDIS_PORT закрылся"
  echo "kill_redis.sh: Redis уронен (порт $REDIS_PORT недоступен)"
}

do_restore() {
  require_container
  echo "kill_redis.sh: docker start $REDIS_CONTAINER"
  docker start "$REDIS_CONTAINER" >/dev/null
  wait_for redis_ready "redis-cli ping ответил PONG"
  echo "kill_redis.sh: Redis восстановлен ($REDIS_PORT)"
}

case "${1:-cycle}" in
  kill)    do_kill ;;
  restore) do_restore ;;
  cycle)   do_kill; do_restore ;;
  *) die "использование: $0 [kill|restore|cycle]" ;;
esac
