#!/usr/bin/env python3
"""plot.py — П34: график горутин во время soak-нагрузки.

DoD П34: 10–15 минут нагрузки, число горутин стабильно, утечек нет;
график в README.

Как это работает:
  1. Во время нагрузки скрипт опрашивает /debug/pprof/goroutine?debug=1
     раз в --interval секунд и пишет CSV: метка времени, число горутин.
  2. После нагрузки рисует график по CSV и сохраняет PNG.
  3. По --readme обновляет раздел Load в README между маркерами
     <!-- load-report:start --> ... <!-- load-report:end -->.
     В CI передавайте --readme '' — README там не трогаем.

Ожидаемая картина: линия колеблется в узком диапазоне и возвращается
к стартовому уровню. Утечка выглядит как ступеньки вверх, которые
не возвращаются — на графике это видно сразу.

Использование:
  # во время нагрузки (в фоне): ./scripts/load/plot.py sample
  # после нагрузки:             ./scripts/load/plot.py render [--readme]
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

PPROF_ADDR_DEFAULT = "localhost:6060"
CSV_PATH_DEFAULT = "/tmp/goroutines.csv"
PNG_PATH_DEFAULT = "docs/img/goroutines.png"
README_PATH_DEFAULT = "README.md"
README_MARKERS = ("<!-- load-report:start -->", "<!-- load-report:end -->")

TOTAL_RE = re.compile(r"goroutine profile: total (\d+)")


def fetch_goroutines(addr: str, timeout: float = 5.0) -> int:
    """Снимок числа горутин с pprof-эндпоинта. Бросает RuntimeError."""
    url = f"http://{addr}/debug/pprof/goroutine?debug=1"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
    except (urllib.error.URLError, OSError) as exc:
        raise RuntimeError(f"pprof недоступен на {addr}: {exc}") from exc

    match = TOTAL_RE.search(body)
    if not match:
        raise RuntimeError("не нашли 'goroutine profile: total N' в ответе pprof")
    return int(match.group(1))


def sample(args: argparse.Namespace) -> int:
    """Цикл опроса до остановки. Пишет CSV в append-режиме."""
    deadline = time.monotonic() + args.duration
    csv_path = Path(args.csv)
    header_needed = not csv_path.exists()
    last_err_logged = False

    with csv_path.open("a", newline="") as f:
        writer = csv.writer(f)
        if header_needed:
            writer.writerow(["timestamp", "goroutines"])

        while time.monotonic() < deadline:
            try:
                n = fetch_goroutines(args.pprof_addr)
            except RuntimeError as exc:
                # Сервис может коротко «дрогнуть» под нагрузкой — не роняем
                # сэмплер, но логируем, чтобы не маскировать проблему.
                if not last_err_logged:
                    print(f">>> WARN: {exc}", file=sys.stderr)
                    last_err_logged = True
                time.sleep(args.interval)
                continue

            last_err_logged = False
            writer.writerow([
                datetime.now().isoformat(timespec="seconds"),
                n,
            ])
            f.flush()
            if args.verbose:
                print(f">>> goroutines: {n}")
            time.sleep(args.interval)

    print(f">>> сэмплы записаны в {csv_path}")
    return 0


def render(args: argparse.Namespace) -> int:
    """Рисует график по CSV и печатает вердикт по дельте."""
    try:
        import matplotlib
        matplotlib.use("Agg")  # без дисплея — для CI-раннера
        import matplotlib.pyplot as plt
    except ImportError:
        print(">>> ОШИБКА: нужен matplotlib (pip install matplotlib)", file=sys.stderr)
        return 1

    csv_path = Path(args.csv)
    if not csv_path.exists():
        print(f">>> ОШИБКА: нет {csv_path} — сначала запусти {sys.argv[0]} sample во время нагрузки",
              file=sys.stderr)
        return 1

    timestamps: list[datetime] = []
    counts: list[int] = []
    with csv_path.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                timestamps.append(datetime.fromisoformat(row["timestamp"]))
                counts.append(int(row["goroutines"]))
            except (KeyError, ValueError):
                continue  # повреждённые строки пропускаем, а не падаем

    if len(counts) < 2:
        print(">>> ОШИБКА: меньше двух сэмплов — график строить не из чего", file=sys.stderr)
        return 1

    start, end = counts[0], counts[-1]
    peak = max(counts)
    delta = end - start
    # Утечка — рост в конце относительно старта. Допуск на нормальные
    # колебания воркеров и GC — тот же, что в pprof.sh (25 по умолчанию),
    # чтобы оба инструмента говорили на одном языке «стабильно/утечка».
    tolerance = args.tolerance
    verdict = "PASS" if abs(delta) <= tolerance else "FAIL"

    png_path = Path(args.png)
    png_path.parent.mkdir(parents=True, exist_ok=True)

    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.plot(timestamps, counts, linewidth=1.2)
    ax.set_title(f"Goroutines during soak load ({args.label})")
    ax.set_xlabel("time")
    ax.set_ylabel("goroutines")
    ax.grid(True, alpha=0.3)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(png_path, dpi=120)
    plt.close(fig)

    print(f">>> график: {png_path}")
    print(f">>> goroutines: start={start} end={end} peak={peak} delta={delta} (допуск ±{tolerance})")
    print(f">>> DoD П34 (goroutine leak): {verdict}")

    summary = {
        "goroutines_start": start,
        "goroutines_end": end,
        "goroutines_peak": peak,
        "delta": delta,
        "tolerance": tolerance,
        "verdict": verdict,
        "png": str(png_path),
    }
    if args.readme:
        update_readme(args.readme, summary)
        print(f">>> раздел Load в {args.readme} обновлён")

    return 0 if verdict == "PASS" else 1


def update_readme(readme_path: str, summary: dict) -> None:
    """Обновляет раздел Load между маркерами, не трогая остальной README."""
    path = Path(readme_path)
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    begin, end = README_MARKERS

    rel_png = Path(summary["png"]).as_posix()
    # Формулировка честная: вердикт FAIL не маскируем словом «утечек нет».
    goroutine_line = (
        f"Goroutines: start={summary['goroutines_start']}, "
        f"end={summary['goroutines_end']}, peak={summary['goroutines_peak']}, "
        f"delta={summary['delta']} (допуск ±{summary['tolerance']}) — "
        + ("утечек нет." if summary["verdict"] == "PASS"
           else "**вероятная утечка** — см. pprof-артефакты.")
    )
    block = (
        f"{begin}\n"
        "## Load\n\n"
        "- RPS, p99, published: см. [docs/load-report.md](docs/load-report.md)\n"
        f"- {goroutine_line}\n\n"
        f"![Goroutines during soak load]({rel_png})\n\n"
        f"{end}"
    )

    if begin in text and end in text:
        head, tail = text.split(begin, 1)
        _, tail = tail.split(end, 1)
        text = head + block + tail
    elif begin in text or end in text:
        raise RuntimeError("в README только один из двух маркеров — исправь разметку")
    else:
        if text and not text.endswith("\n"):
            text += "\n"
        text += "\n" + block + "\n"

    path.write_text(text, encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="П34: сбор и рендер графика горутин во время soak-нагрузки")
    sub = parser.add_subparsers(dest="command", required=True)

    p_sample = sub.add_parser("sample", help="опрашивать pprof и писать CSV (запускать во время нагрузки)")
    p_sample.add_argument("--pprof-addr", default=PPROF_ADDR_DEFAULT)
    p_sample.add_argument("--csv", default=CSV_PATH_DEFAULT)
    p_sample.add_argument("--interval", type=float, default=10.0, help="секунды между сэмплами")
    p_sample.add_argument("--duration", type=float, default=900.0, help="секунды; 900 = 15 минут")
    p_sample.add_argument("-v", "--verbose", action="store_true")

    p_render = sub.add_parser("render", help="построить график и вердикт по CSV")
    p_render.add_argument("--csv", default=CSV_PATH_DEFAULT)
    p_render.add_argument("--png", default=PNG_PATH_DEFAULT)
    p_render.add_argument("--readme", default=README_PATH_DEFAULT, help="обновить раздел Load; '' чтобы не трогать README")
    p_render.add_argument("--tolerance", type=int, default=25, help="допуск дельты горутин (как в pprof.sh)")
    p_render.add_argument("--label", default="12–15 мин soak", help="подпись графика")

    return parser


def main() -> int:
    args = build_parser().parse_args()
    return sample(args) if args.command == "sample" else render(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\n>>> остановлено пользователем", file=sys.stderr)
        sys.exit(130)
    except RuntimeError as exc:
        print(f">>> ОШИБКА: {exc}", file=sys.stderr)
        sys.exit(1)
