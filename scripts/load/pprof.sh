#!/usr/bin/env bash
set -euo pipefail

# scripts/load/pprof.sh — П34: снимаем goroutine-профиль до и после нагрузки.
#
# Использование:
#   ./scripts/load/pprof.sh before    # снимок ДО нагрузки
#   ./scripts/load/pprof.sh after     # снимок ПОСЛЕ нагрузки + вердикт
#
# Оба снимка сохраняются и как бинарные профили (для go tool pprof), и
# как текстовые (debug=1 — оттуда берём число горутин).
#
# Требования:
#   - сервис отвечает на PPROF_ADDR (по умолчанию localhost:6060),
#     то есть в нём импортирован net/http/pprof (эндпоинт /debug/pprof);
#   - "before" вызывается до loadgen.sh, "after" — после него.
#
# Артефакты:
#   /tmp/pprof-goroutine-before.pprof — бинарный профиль до
#   /tmp/pprof-goroutine-after.pprof  — бинарный профиль после
#   /tmp/pprof-summary.json           — счётчики и вердикт (для soak.yml)
#
# Переменные окружения:
#   PPROF_ADDR               — адрес pprof (по умолчанию localhost:6060)
#   PPROF_DELTA_TOLERANCE    — допустимая дельта горутин (по умолчанию 25)
#
# DoD П34: число горутин до и после стабильно, утечек нет.

PPROF_ADDR="${PPROF_ADDR:-localhost:6060}"
# Допуск на нормальные колебания (GC, keepalive-коннекты, пулы воркеров).
# Утечка выглядит как устойчивый рост на сотни и тысячи — в допуск не попадёт.
TOLERANCE="${PPROF_DELTA_TOLERANCE:-25}"

BEFORE_PPROF="/tmp/pprof-goroutine-before.pprof"
AFTER_PPROF="/tmp/pprof-goroutine-after.pprof"
BEFORE_COUNT="/tmp/pprof-before.count"
AFTER_COUNT="/tmp/pprof-after.count"
SUMMARY="/tmp/pprof-summary.json"

cmd="${1:-}"

if [[ "$cmd" != "before" && "$cmd" != "after" ]]; then
  echo ">>> использование: $0 {before|after}"
  exit 2
fi

fetch_snapshot() {
  local dest_pprof="$1" dest_count="$2"

  # Бинарный профиль — для разбора через go tool pprof, если вердикт FAIL.
  curl -sf -o "$dest_pprof" "http://$PPROF_ADDR/debug/pprof/goroutine?debug=0" || {
    echo ">>> ОШИБКА: не удалось получить goroutine-профиль с $PPROF_ADDR"
    echo ">>> проверь: сервис жив? поднят ли net/http/pprof? порт верный?"
    return 1
  }

  # Текстовый профиль — первая строка: "goroutine profile: total N".
  # Без head: при pipefail ранний выход head роняет curl по SIGPIPE (код 141).
  curl -sf "http://$PPROF_ADDR/debug/pprof/goroutine?debug=1" \
    | sed -n -E '1s/.*total ([0-9]+).*/\1/p' > "$dest_count"

  local n
  n=$(cat "$dest_count")
  if ! [[ "$n" =~ ^[0-9]+$ ]]; then
    echo ">>> ОШИБКА: не удалось распарсить число горутин из ответа pprof"
    return 1
  fi
  echo ">>> goroutines ($PPROF_ADDR): $n  → $dest_pprof"
}

case "$cmd" in
  before)
    fetch_snapshot "$BEFORE_PPROF" "$BEFORE_COUNT"
    ;;

  after)
    if [[ ! -s "$BEFORE_COUNT" ]]; then
      echo ">>> ОШИБКА: нет снимка 'before' — сначала выполни $0 before"
      exit 1
    fi
    fetch_snapshot "$AFTER_PPROF" "$AFTER_COUNT"

    local_before=$(cat "$BEFORE_COUNT")
    local_after=$(cat "$AFTER_COUNT")
    delta=$((local_after - local_before))

    VERDICT=PASS
    if (( local_after < local_before )); then
      # Уменьшение — не утечка (недогруженные воркеры завершились), ок.
      :
    elif (( delta > TOLERANCE )); then
      VERDICT=FAIL
    fi

    echo ">>> goroutines: before=$local_before after=$local_after delta=$delta (допуск ±$TOLERANCE)"
    echo ">>> DoD П34 (goroutine leak): $VERDICT"

    cat > "$SUMMARY" <<EOF
{
  "goroutines_before": $local_before,
  "goroutines_after": $local_after,
  "delta": $delta,
  "tolerance": $TOLERANCE,
  "verdict": "$VERDICT"
}
EOF
    echo ">>> результат: $SUMMARY"

    if [[ "$VERDICT" == "FAIL" ]]; then
      echo ">>> вероятная утечка; разбираем профиль:"
      echo ">>>   go tool pprof -top $AFTER_PPROF | head -20"
      exit 1
    fi
    ;;
esac
