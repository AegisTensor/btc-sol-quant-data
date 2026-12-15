#!/usr/bin/env python3
"""Incremental Binance Spot OHLCV collector for GitHub Actions.

Public market-data endpoints only. No API key, account access, or trading.
Closed candles are stored for BTCUSDT, ETHUSDT, SOLUSDT and XRPUSDT at 1h, 4h and 1d.
Existing historical gaps are re-queried through bounded REST requests.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from data_quality import (
    find_missing_ranges,
    known_market_halt_ids_for_interval,
    quality,
)

BASES = ["https://data-api.binance.vision", "https://api.binance.com"]
INTERVAL_MS = {"1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"]
FIELDS = [
    "symbol", "interval", "open_time_ms", "open_time_utc",
    "open", "high", "low", "close", "volume",
    "close_time_ms", "close_time_utc", "quote_asset_volume",
    "number_of_trades", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
]
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
HISTORY = DATA / "history"
KNOWN_EVENTS_PATH = ROOT / "config" / "known_market_events.json"


def utc(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, tz=dt.timezone.utc).isoformat()


def date_ms(value: str) -> int:
    try:
        parsed = dt.datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("start-date must use YYYY-MM-DD") from exc
    return int(parsed.timestamp() * 1000)


def load_known_market_events() -> list[dict]:
    """Load the versioned, source-documented exchange-event registry."""
    payload = json.loads(KNOWN_EVENTS_PATH.read_text(encoding="utf-8"))
    if payload.get("schema_version") != 1 or not isinstance(payload.get("events"), list):
        raise RuntimeError(f"Invalid known market events file: {KNOWN_EVENTS_PATH}")
    for event in payload["events"]:
        if not event.get("id") or not event.get("start_utc") or not event.get("resume_utc"):
            raise RuntimeError(f"Known market event is missing required fields: {event}")
    return payload["events"]


def get_json(base: str, path: str, params: dict | None = None, timeout: int = 30):
    query = urllib.parse.urlencode(params or {})
    url = base + path + (("?" + query) if query else "")
    request = urllib.request.Request(url, headers={
        "User-Agent": "BTC-ETH-SOL-XRP-Quant-Data-Pipeline/4.0",
        "Accept": "application/json",
    })
    with urllib.request.urlopen(request, timeout=timeout) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}: {url}")
        return json.loads(response.read().decode("utf-8"))


def connect():
    errors = []
    for base in BASES:
        try:
            server = int(get_json(base, "/api/v3/time")["serverTime"])
            print(f"[OK] Binance endpoint: {base}; server UTC={utc(server)}")
            return base, server
        except Exception as exc:
            errors.append(f"{base}: {type(exc).__name__}: {exc}")
            print(f"[WARN] {errors[-1]}")
    raise RuntimeError(
        "No se pudo conectar a los endpoints públicos de Binance:\n"
        + "\n".join(errors)
    )


def read_existing(path: Path):
    """Read the complete CSV schema; fail rather than silently skip bad rows."""
    if not path.exists():
        return []
    rows = []
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != FIELDS:
            raise RuntimeError(
                f"CSV schema mismatch in {path}: expected {FIELDS}, got {reader.fieldnames}"
            )
        for line_number, row in enumerate(reader, start=2):
            if None in row or any(value is None for value in row.values()):
                raise RuntimeError(f"Malformed CSV row in {path}:{line_number}")
            try:
                int(row["open_time_ms"])
                int(row["close_time_ms"])
            except (TypeError, ValueError) as exc:
                raise RuntimeError(f"Invalid timestamp in {path}:{line_number}") from exc
            rows.append(row)
    return rows


def fetch_new(
    base: str,
    symbol: str,
    interval: str,
    start_ms: int,
    server_ms: int,
    end_ms: int | None = None,
):
    """Fetch closed candles in [start_ms, end_ms], with pagination and retries."""
    results = []
    cursor = start_ms
    page = 0
    query_end_ms = min(server_ms, end_ms) if end_ms is not None else server_ms

    while cursor <= query_end_ms:
        params = {
            "symbol": symbol,
            "interval": interval,
            "startTime": cursor,
            "endTime": query_end_ms,
            "limit": 1000,
        }
        last_exc = None
        batch = []
        for attempt in range(5):
            try:
                batch = get_json(base, "/api/v3/klines", params)
                last_exc = None
                break
            except urllib.error.HTTPError as exc:
                last_exc = exc
                if exc.code in (418, 429):
                    delay = min(2 ** (attempt + 1), 30)
                    print(f"[WARN] Binance rate limit {exc.code}; retry en {delay}s")
                    time.sleep(delay)
                elif 500 <= exc.code < 600:
                    time.sleep(min(2 ** attempt, 20))
                else:
                    raise
            except Exception as exc:
                last_exc = exc
                time.sleep(min(2 ** attempt, 20))
        if last_exc is not None:
            raise RuntimeError(f"Descarga fallida {symbol} {interval}: {last_exc}")
        if not batch:
            break

        for candle in batch:
            open_ms = int(candle[0])
            close_ms = int(candle[6])
            if open_ms < start_ms or open_ms > query_end_ms:
                continue
            # Exclude current/incomplete candles using Binance server time.
            if close_ms >= server_ms:
                continue
            results.append({
                "symbol": symbol,
                "interval": interval,
                "open_time_ms": str(open_ms),
                "open_time_utc": utc(open_ms),
                "open": str(candle[1]),
                "high": str(candle[2]),
                "low": str(candle[3]),
                "close": str(candle[4]),
                "volume": str(candle[5]),
                "close_time_ms": str(close_ms),
                "close_time_utc": utc(close_ms),
                "quote_asset_volume": str(candle[7]),
                "number_of_trades": str(candle[8]),
                "taker_buy_base_asset_volume": str(candle[9]),
                "taker_buy_quote_asset_volume": str(candle[10]),
            })

        page += 1
        last_open = int(batch[-1][0])
        new_cursor = last_open + 1
        if new_cursor <= cursor:
            raise RuntimeError("Paginación detenida: el cursor no avanzó.")
        cursor = new_cursor
        print(f"    página {page}: {len(batch)} velas consultadas")
        if len(batch) < 1000:
            break
        time.sleep(0.12)
    return results


def write_csv(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
        handle.flush()
    temporary.replace(path)


def merge_rows(existing: list[dict], incoming: list[dict]):
    """Merge by open time and report the number of duplicate rows collapsed."""
    by_open = {}
    duplicate_count = 0
    for row in [*existing, *incoming]:
        key = int(row["open_time_ms"])
        if key in by_open:
            duplicate_count += 1
        by_open[key] = row
    merged = [by_open[key] for key in sorted(by_open)]
    return merged, duplicate_count


def recover_gaps(
    base: str,
    symbol: str,
    interval: str,
    rows: list[dict],
    server_ms: int,
    known_market_halts: list[dict] | None = None,
):
    """Re-query unexplained gaps only; confirmed exchange halts are not retryable."""
    step = INTERVAL_MS[interval]
    ranges = find_missing_ranges(rows, step)
    recovered = []
    attempts = []
    skipped_known_halt_intervals = 0

    for start_ms, end_open_ms in ranges:
        retryable_opens = []
        for open_time_ms in range(start_ms, end_open_ms + 1, step):
            event_ids = known_market_halt_ids_for_interval(
                open_time_ms, step, symbol, known_market_halts
            )
            if event_ids:
                skipped_known_halt_intervals += 1
            else:
                retryable_opens.append(open_time_ms)

        # Split retryable opens into bounded contiguous ranges. Known halt
        # intervals are deliberately left absent instead of querying forever.
        retryable_ranges = []
        for open_time_ms in retryable_opens:
            if (
                retryable_ranges
                and open_time_ms == retryable_ranges[-1][1] + step
            ):
                retryable_ranges[-1] = (retryable_ranges[-1][0], open_time_ms)
            else:
                retryable_ranges.append((open_time_ms, open_time_ms))

        for retry_start_ms, retry_end_open_ms in retryable_ranges:
            bounded_end_ms = retry_end_open_ms + step - 1
            batch = fetch_new(
                base,
                symbol,
                interval,
                retry_start_ms,
                server_ms,
                end_ms=bounded_end_ms,
            )
            accepted = [
                row for row in batch
                if retry_start_ms <= int(row["open_time_ms"]) <= retry_end_open_ms
            ]
            recovered.extend(accepted)
            attempts.append({
                "start_open_utc": utc(retry_start_ms),
                "end_open_utc": utc(retry_end_open_ms),
                "rows_recovered": len(accepted),
            })

    return recovered, attempts, skipped_known_halt_intervals


def format_status_row(key: str, item: dict) -> str:
    """Render one row matching the twelve-column data-quality report table."""
    q = item["quality"]
    return (
        f"| {key} | {q['rows']} | {q['last_close_utc']} | "
        f"{q['freshness_status']} | {q['gaps_count']} | "
        f"{q['known_market_halt_gaps_count']} | {q['unexplained_gaps_count']} | "
        f"{item['recovered_rows_this_run']} | {q['invalid_ohlc_count']} | "
        f"{q['known_market_halt_close_time_anomalies_count']} | "
        f"{q['unexplained_close_time_anomalies_count']} | {q['quality_status']} |"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--start-date",
        default="2023-01-01",
        help="Inicio UTC del backfill inicial (YYYY-MM-DD)",
    )
    args = parser.parse_args()
    start_ms = date_ms(args.start_date)
    base, server_ms = connect()
    known_market_events = load_known_market_events()
    HISTORY.mkdir(parents=True, exist_ok=True)

    generated_at = dt.datetime.now(dt.timezone.utc).isoformat()
    manifest = {
        "schema_version": 2,
        "generated_at_utc": generated_at,
        "binance_server_time_utc": utc(server_ms),
        "source": base,
        "market": "Binance Spot",
        "api_key_used": False,
        "trading_access_used": False,
        "timestamp_unit": "milliseconds",
        "closed_candles_only": True,
        "known_market_events": known_market_events,
        "datasets": {},
    }
    latest = {
        "schema_version": 2,
        "generated_at_utc": generated_at,
        "binance_server_time_utc": utc(server_ms),
        "source": base,
        "market": "Binance Spot",
        "known_market_events": known_market_events,
        "datasets": {},
    }

    for symbol in SYMBOLS:
        for interval, step in INTERVAL_MS.items():
            key = f"{symbol}_{interval}"
            path = HISTORY / f"{key}.csv"
            existing = read_existing(path)
            if existing:
                first_by_open, duplicates_before = merge_rows(existing, [])
                since = int(first_by_open[-1]["open_time_ms"]) + 1
            else:
                first_by_open, duplicates_before = [], 0
                since = start_ms

            print(f"\n[DATA] {key}: existente={len(existing)}; desde={utc(since)}")
            incremental = fetch_new(base, symbol, interval, since, server_ms)
            merged, duplicates_after_incremental = merge_rows(first_by_open, incremental)

            (
                recovered,
                recovery_attempts,
                skipped_known_halt_intervals,
            ) = recover_gaps(
                base,
                symbol,
                interval,
                merged,
                server_ms,
                known_market_events,
            )
            merged, duplicates_after_recovery = merge_rows(merged, recovered)
            duplicate_count = (
                duplicates_before
                + duplicates_after_incremental
                + duplicates_after_recovery
            )

            write_csv(path, merged)
            q = quality(
                merged,
                step,
                duplicate_rows_collapsed=duplicate_count,
                server_time_ms=server_ms,
                known_market_halts=known_market_events,
            )
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            manifest["datasets"][key] = {
                "file": f"data/history/{path.name}",
                "sha256": digest,
                "quality": q,
                "new_rows_this_run": len(incremental),
                "recovered_rows_this_run": len(recovered),
                "recovery_attempts": recovery_attempts,
                "recovery_skipped_known_halt_intervals": skipped_known_halt_intervals,
            }
            latest["datasets"][key] = {
                "file": f"data/history/{path.name}",
                "quality": q,
                "last_72_closed_candles": merged[-72:],
            }
            print(
                f"[OK] {key}: total={len(merged)}, nuevas={len(incremental)}, "
                f"recuperadas={len(recovered)}, "
                f"huecos={q['gaps_count']} "
                f"(halt conocido={q['known_market_halt_gaps_count']}, "
                f"sin explicar={q['unexplained_gaps_count']}), "
                f"reintentos omitidos por halt={skipped_known_halt_intervals}, "
                f"estado={q['quality_status']}"
            )

    DATA.mkdir(parents=True, exist_ok=True)
    (DATA / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (DATA / "latest.json").write_text(
        json.dumps(latest, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    report = [
        "# Estado de datos BTC/ETH/SOL/XRP",
        "",
        f"- Generado UTC: {manifest['generated_at_utc']}",
        f"- Hora Binance UTC: {manifest['binance_server_time_utc']}",
        f"- Fuente: {base}",
        "- Mercado: Binance Spot",
        "- API Key: no utilizada",
        "- Permisos de trading: no utilizados",
        "",
        "| Dataset | Velas | Último cierre UTC | Frescura | Huecos | Huecos por halt | Huecos sin explicar | Recuperadas | OHLC inválidas | Cierres acortados por halt | Cierres anómalos sin explicar | Estado |",
        "|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for key, item in manifest["datasets"].items():
        report.append(format_status_row(key, item))
    report += [
        "",
        "## Interrupciones de mercado conocidas",
    ]
    for event in known_market_events:
        report.append(
            f"- {event['id']}: {event['market']}, desde {event['start_utc']} "
            f"hasta {event['resume_utc']}. {event['reason']}"
        )
        for source in event.get("sources", []):
            report.append(f"  - Fuente: [{source['label']}]({source['url']})")
    report += [
        "",
        "## Advertencias",
        "- Los huecos que coinciden íntegramente con una interrupción documentada se clasifican como KNOWN_MARKET_HALT y no se reintentan.",
        "- Nunca se crean velas sintéticas ni se arrastran precios a través de una interrupción.",
        "- Los huecos y cierres anómalos que no estén cubiertos por un evento conocido permanecen DEGRADED.",
        "- Para indicadores y backtests temporales, respetar los huecos y la discontinuidad en la reanudación del mercado.",
        "- La frescura se compara con la última vela que debería estar cerrada según la hora del servidor Binance.",
        "- Revisar manifest.json, las fuentes de los eventos y los hashes SHA-256 antes de backtesting.",
    ]
    (ROOT / "reports").mkdir(exist_ok=True)
    (ROOT / "reports" / "data_status.md").write_text(
        "\n".join(report) + "\n", encoding="utf-8"
    )
    print("\n[FIN] Datos y reportes actualizados.")


if __name__ == "__main__":
    main()
