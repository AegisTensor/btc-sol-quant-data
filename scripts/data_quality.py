"""Quality checks and gap detection for Binance kline datasets.

The module deliberately does not invent missing candles. It identifies gaps,
validates observed records, and leaves recovery to the downloader.
"""
from __future__ import annotations

import datetime as dt
import math
from typing import Iterable

_NUMERIC_FIELDS = (
    "open", "high", "low", "close", "volume",
    "quote_asset_volume", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
)


def _utc_ms(value: str) -> int:
    """Parse an ISO-8601 timestamp with an explicit timezone into epoch ms."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("event timestamps must be non-empty ISO-8601 strings")
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"event timestamp must include a timezone: {value}")
    return int(parsed.timestamp() * 1000)


def _event_applies(event: dict, symbol: str | None) -> bool:
    symbols = event.get("symbols", [])
    return symbol is None or not symbols or symbol in symbols


def known_market_halt_ids_for_interval(
    open_time_ms: int,
    interval_ms: int,
    symbol: str | None,
    known_market_halts: list[dict] | None = None,
) -> list[str]:
    """Return event IDs that fully cover one candle's [open, close+1) interval."""
    if interval_ms <= 0:
        raise ValueError("interval_ms must be positive")

    matched = []
    interval_end_exclusive = open_time_ms + interval_ms
    for event in known_market_halts or []:
        if not _event_applies(event, symbol):
            continue
        start_ms = _utc_ms(event["start_utc"])
        resume_ms = _utc_ms(event["resume_utc"])
        if start_ms >= resume_ms:
            raise ValueError(f"known market halt has invalid bounds: {event.get('id')}")
        if start_ms <= open_time_ms and interval_end_exclusive <= resume_ms:
            matched.append(str(event["id"]))
    return matched


def _known_halt_ids_for_shortened_candle(
    close_time_ms: int,
    expected_close_time_ms: int,
    symbol: str | None,
    known_market_halts: list[dict] | None = None,
) -> list[str]:
    """Classify a short close only when the omitted tail is inside a known halt."""
    truncated_from_ms = close_time_ms + 1
    truncated_until_exclusive_ms = expected_close_time_ms + 1
    if truncated_from_ms >= truncated_until_exclusive_ms:
        return []

    matched = []
    for event in known_market_halts or []:
        if not _event_applies(event, symbol):
            continue
        start_ms = _utc_ms(event["start_utc"])
        resume_ms = _utc_ms(event["resume_utc"])
        if start_ms >= resume_ms:
            raise ValueError(f"known market halt has invalid bounds: {event.get('id')}")
        if start_ms <= truncated_from_ms and truncated_until_exclusive_ms <= resume_ms:
            matched.append(str(event["id"]))
    return matched


def find_missing_ranges(rows: Iterable[dict], interval_ms: int) -> list[tuple[int, int]]:
    """Return inclusive (start_open_ms, end_open_ms) ranges of absent opens.

    Only timestamp-aligned gaps are returned. Misaligned timestamps are
    reported separately by quality(); this function never fabricates rows.
    """
    if interval_ms <= 0:
        raise ValueError("interval_ms must be positive")

    opens = sorted({int(row["open_time_ms"]) for row in rows})
    ranges: list[tuple[int, int]] = []
    for previous, current in zip(opens, opens[1:]):
        delta = current - previous
        if delta <= interval_ms:
            continue
        first_missing = previous + interval_ms
        last_missing = current - interval_ms
        if first_missing <= last_missing:
            if ranges and first_missing == ranges[-1][1] + interval_ms:
                ranges[-1] = (ranges[-1][0], last_missing)
            else:
                ranges.append((first_missing, last_missing))
    return ranges


def quality(
    rows: list[dict],
    interval_ms: int,
    *,
    duplicate_rows_collapsed: int = 0,
    server_time_ms: int | None = None,
    known_market_halts: list[dict] | None = None,
) -> dict:
    """Validate OHLCV and distinguish confirmed exchange halts from unexplained gaps."""
    if interval_ms <= 0:
        raise ValueError("interval_ms must be positive")

    ordered = sorted(rows, key=lambda row: int(row["open_time_ms"]))
    opens = [int(row["open_time_ms"]) for row in ordered]
    gaps = find_missing_ranges(ordered, interval_ms)
    symbol = ordered[0].get("symbol") if ordered else None
    known_halt_ids: set[str] = set()
    known_halt_gaps_count = 0
    unexplained_gaps_count = 0
    gap_examples = []

    for start, end in gaps:
        missing_count = ((end - start) // interval_ms) + 1
        covered_count = 0
        gap_event_ids: set[str] = set()
        for open_time_ms in range(start, end + 1, interval_ms):
            event_ids = known_market_halt_ids_for_interval(
                open_time_ms, interval_ms, symbol, known_market_halts
            )
            if event_ids:
                covered_count += 1
                gap_event_ids.update(event_ids)
        unexplained_count = missing_count - covered_count
        known_halt_gaps_count += covered_count
        unexplained_gaps_count += unexplained_count
        known_halt_ids.update(gap_event_ids)
        gap_examples.append({
            "from_open_time_ms": start,
            "to_open_time_ms": end,
            "missing_intervals_estimate": missing_count,
            "known_market_halt_intervals": covered_count,
            "unexplained_intervals": unexplained_count,
            "classification": (
                "KNOWN_MARKET_HALT" if covered_count == missing_count
                else "MIXED" if covered_count
                else "UNEXPLAINED"
            ),
            "known_market_halt_ids": sorted(gap_event_ids),
        })

    invalid_ohlc: list[str] = []
    invalid_values: list[str] = []
    misaligned: list[str] = []
    close_time_anomalies: list[dict] = []

    for row in ordered:
        label = row.get("open_time_utc") or str(row.get("open_time_ms"))
        try:
            values = {key: float(row[key]) for key in _NUMERIC_FIELDS}
            if not all(math.isfinite(value) for value in values.values()):
                raise ValueError("non-finite numeric value")
            trades = int(row["number_of_trades"])
            open_ms = int(row["open_time_ms"])
            close_ms = int(row["close_time_ms"])
        except (KeyError, TypeError, ValueError, OverflowError):
            invalid_values.append(label)
            continue

        if open_ms % interval_ms != 0:
            misaligned.append(label)

        o, h, low, c = (
            values["open"], values["high"], values["low"], values["close"]
        )
        if (
            min(o, h, low, c) <= 0
            or not (low <= min(o, c) <= max(o, c) <= h)
        ):
            invalid_ohlc.append(label)

        if (
            values["volume"] < 0
            or values["quote_asset_volume"] < 0
            or values["taker_buy_base_asset_volume"] < 0
            or values["taker_buy_quote_asset_volume"] < 0
            or trades < 0
            or values["taker_buy_base_asset_volume"] > values["volume"] + 1e-9
            or values["taker_buy_quote_asset_volume"] > values["quote_asset_volume"] + 1e-7
        ):
            invalid_values.append(label)

        expected_close_ms = open_ms + interval_ms - 1
        if close_ms < open_ms or close_ms > expected_close_ms:
            close_time_anomalies.append({
                "open_time_utc": label,
                "open_time_ms": open_ms,
                "close_time_ms": close_ms,
                "expected_close_time_ms": expected_close_ms,
                "kind": "outside_interval",
                "classification": "UNEXPLAINED",
                "known_market_halt_ids": [],
            })
        elif close_ms != expected_close_ms:
            event_ids = _known_halt_ids_for_shortened_candle(
                close_ms, expected_close_ms, symbol, known_market_halts
            )
            known_halt_ids.update(event_ids)
            # The shortened candle is retained; only its missing tail is classified.
            close_time_anomalies.append({
                "open_time_utc": label,
                "open_time_ms": open_ms,
                "close_time_ms": close_ms,
                "expected_close_time_ms": expected_close_ms,
                "kind": "short_interval",
                "classification": "KNOWN_MARKET_HALT" if event_ids else "UNEXPLAINED",
                "known_market_halt_ids": event_ids,
            })

    latest_open_ms = int(ordered[-1]["open_time_ms"]) if ordered else None
    expected_last_closed_open_ms = None
    freshness_lag_ms = None
    freshness_status = "UNKNOWN"
    if server_time_ms is not None:
        expected_last_closed_open_ms = (
            (server_time_ms // interval_ms) * interval_ms - interval_ms
        )
        if latest_open_ms is None:
            freshness_status = "STALE"
        elif latest_open_ms < expected_last_closed_open_ms:
            freshness_status = "STALE"
            freshness_lag_ms = expected_last_closed_open_ms - latest_open_ms
        elif latest_open_ms > expected_last_closed_open_ms:
            freshness_status = "FUTURE"
        else:
            freshness_status = "CURRENT"
            freshness_lag_ms = 0

    known_halt_close_time_anomalies_count = sum(
        item["classification"] == "KNOWN_MARKET_HALT"
        for item in close_time_anomalies
    )
    unexplained_close_time_anomalies_count = (
        len(close_time_anomalies) - known_halt_close_time_anomalies_count
    )

    degraded = any((
        unexplained_gaps_count > 0,
        bool(invalid_ohlc),
        bool(invalid_values),
        bool(misaligned),
        unexplained_close_time_anomalies_count > 0,
        duplicate_rows_collapsed > 0,
        freshness_status in ("STALE", "FUTURE"),
    ))
    has_known_halt = (
        known_halt_gaps_count > 0
        or known_halt_close_time_anomalies_count > 0
    )
    quality_status = (
        "DEGRADED" if degraded
        else "KNOWN_MARKET_HALT" if has_known_halt
        else "HEALTHY"
    )

    return {
        "rows": len(ordered),
        "first_open_utc": ordered[0]["open_time_utc"] if ordered else None,
        "last_open_utc": ordered[-1]["open_time_utc"] if ordered else None,
        "last_close_utc": ordered[-1]["close_time_utc"] if ordered else None,
        "gaps_count": sum(((end - start) // interval_ms) + 1 for start, end in gaps),
        "gap_ranges_count": len(gaps),
        "gap_examples": gap_examples[:20],
        "known_market_halt_gaps_count": known_halt_gaps_count,
        "unexplained_gaps_count": unexplained_gaps_count,
        "known_market_halt_close_time_anomalies_count": known_halt_close_time_anomalies_count,
        "unexplained_close_time_anomalies_count": unexplained_close_time_anomalies_count,
        "known_market_halt_ids": sorted(known_halt_ids),
        "invalid_ohlc_count": len(invalid_ohlc),
        "invalid_ohlc_rows": invalid_ohlc[:20],
        "invalid_values_count": len(invalid_values),
        "invalid_values_rows": invalid_values[:20],
        "misaligned_timestamps_count": len(misaligned),
        "misaligned_timestamps": misaligned[:20],
        "close_time_anomalies_count": len(close_time_anomalies),
        "close_time_anomalies": close_time_anomalies[:20],
        "duplicate_rows_collapsed": duplicate_rows_collapsed,
        "freshness_status": freshness_status,
        "expected_last_closed_open_ms": expected_last_closed_open_ms,
        "freshness_lag_ms": freshness_lag_ms,
        "quality_status": quality_status,
    }
