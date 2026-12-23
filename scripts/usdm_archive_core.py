"""Pure, offline primitives for Binance USD-M archive normalization.

No network, filesystem writes, environment access, or third-party dependencies.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Sequence

ALLOWED_SYMBOLS = frozenset({"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"})
PRICE_DATASETS = frozenset({"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"})
DATASETS = PRICE_DATASETS | {"metrics", "fundingRate"}

KLINE_COLUMNS = (
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume", "ignore",
)
METRICS_COLUMNS = (
    "create_time", "symbol", "sum_open_interest", "sum_open_interest_value",
    "count_toptrader_long_short_ratio", "sum_toptrader_long_short_ratio",
    "count_long_short_ratio", "sum_taker_long_short_vol_ratio",
)
METRICS_REQUIRED_COLUMNS = ("sum_open_interest", "sum_open_interest_value")
METRICS_NUMERIC_COLUMNS = METRICS_COLUMNS[2:]
FUNDING_COLUMNS = ("calc_time", "funding_interval_hours", "last_funding_rate")

_KLINE_HEADER_ALIASES = {
    "open_time": "open_time",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "close_time": "close_time",
    "quote_volume": "quote_asset_volume",
    "quote_asset_volume": "quote_asset_volume",
    "count": "number_of_trades",
    "number_of_trades": "number_of_trades",
    "taker_buy_volume": "taker_buy_base_asset_volume",
    "taker_buy_base_asset_volume": "taker_buy_base_asset_volume",
    "taker_buy_quote_volume": "taker_buy_quote_asset_volume",
    "taker_buy_quote_asset_volume": "taker_buy_quote_asset_volume",
    "ignore": "ignore",
}
_MIN_TIMESTAMP = datetime(2019, 1, 1, tzinfo=timezone.utc)
_MAX_TIMESTAMP = datetime(2100, 1, 1, tzinfo=timezone.utc)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MONTHLY_PUBLICATION_MARGIN_HOURS = 24

GATE_STATUS_DESCRIPTIONS = {
    "CURRENT": "El rango solicitado alcanza el último mes publicable y los datos pasan el control de frescura y calidad.",
    "STALE": "El rango solicitado alcanza el último mes publicable, pero la serie supera la antigüedad máxima configurada.",
    "DEGRADED": "El rango no está bloqueado, pero presenta datos parciales, pendientes, problemas de cobertura o un alcance de frescura insuficiente.",
    "HISTORICAL_RANGE_COMPLETE": "El rango termina antes del último mes publicable; su antigüedad frente al reloj actual no lo convierte en STALE. Los huecos clasificados permanecen como advertencias.",
    "BLOCKED": "Hay errores de integridad, esquema, universo, timestamps o huecos no clasificados que impiden validar la serie.",
}


def format_metadata_timestamp(value: datetime) -> str:
    """Format an aware timestamp as UTC ISO-8601 with exactly millisecond precision.

    This formatter is for metadata clocks only. Data timestamps must continue
    through normalize_timestamp(), which rejects sub-millisecond precision.
    """
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("metadata timestamp must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def _add_months(value: date, count: int) -> date:
    index = value.year * 12 + value.month - 1 + count
    return date(index // 12, index % 12 + 1, 1)


def _last_publishable_month(now_utc: datetime) -> date | None:
    """Mirror the USD-M monthly archive publication window used by backfill."""
    month = _add_months(date(now_utc.year, now_utc.month, 1), -1)
    floor = date(2019, 1, 1)
    while month >= floor:
        next_month = _add_months(month, 1)
        first_day = date(next_month.year, next_month.month, 1)
        first_monday = first_day + timedelta(days=(7 - first_day.weekday()) % 7)
        ready_date = first_monday + timedelta(days=1)
        ready_at = datetime.combine(ready_date, datetime.min.time(), tzinfo=timezone.utc)
        if now_utc.astimezone(timezone.utc) >= ready_at:
            return month
        month = _add_months(month, -1)
    return None


def _parse_requested_month(value: Any) -> date:
    if not isinstance(value, str) or re.fullmatch(r"\d{4}-\d{2}", value) is None:
        raise ValueError("expected YYYY-MM")
    year, month = map(int, value.split("-"))
    if not 1 <= month <= 12:
        raise ValueError("invalid month")
    return date(year, month, 1)


class ArchiveError(ValueError):
    """Archive integrity or temporal invariant failed."""


class SchemaMismatch(ArchiveError):
    """CSV structure differs from the explicitly supported schema."""


@dataclass(frozen=True)
class ParsedCSV:
    dataset: str
    columns: tuple[str, ...]
    rows: tuple[dict[str, Any], ...]
    header_present: bool
    symbol: str | None = None


def _validate_symbol(symbol: str | None) -> None:
    if symbol is not None and symbol not in ALLOWED_SYMBOLS:
        raise ValueError(f"unsupported USD-M symbol: {symbol}")


def archive_key(
    symbol: str,
    dataset: str,
    period: str,
    when: date,
    interval: str | None = None,
) -> str:
    """Return the documented archive object key (not a URL)."""
    _validate_symbol(symbol)
    if dataset not in DATASETS:
        raise ValueError(f"unsupported dataset: {dataset}")
    if period not in {"daily", "monthly"}:
        raise ValueError("period must be 'daily' or 'monthly'")
    if dataset in PRICE_DATASETS:
        if interval not in {"1h", "4h", "1d"}:
            raise ValueError("price datasets require interval 1h, 4h or 1d")
        label = when.strftime("%Y-%m-%d" if period == "daily" else "%Y-%m")
        name = f"{symbol}-{interval}-{label}.zip"
        return f"data/futures/um/{period}/{dataset}/{symbol}/{interval}/{name}"
    if interval is not None:
        raise ValueError(f"{dataset} does not take an interval")
    if dataset == "metrics":
        if period != "daily":
            raise ValueError("metrics archive is daily")
        label = when.strftime("%Y-%m-%d")
        name = f"{symbol}-metrics-{label}.zip"
        return f"data/futures/um/daily/metrics/{symbol}/{name}"
    if period != "monthly":
        raise ValueError("fundingRate archive is monthly")
    label = when.strftime("%Y-%m")
    name = f"{symbol}-fundingRate-{label}.zip"
    return f"data/futures/um/monthly/fundingRate/{symbol}/{name}"


def parse_checksum(sidecar: str | bytes, archive_filename: str | None = None) -> str:
    """Parse a SHA-256 sidecar, rejecting malformed and ambiguous contents."""
    text = sidecar.decode("ascii", "strict") if isinstance(sidecar, bytes) else sidecar
    matches: list[tuple[str, str | None]] = []
    for line in text.splitlines():
        match = re.fullmatch(r"\s*([0-9a-fA-F]{64})(?:\s+\*?(.+?))?\s*", line)
        if match:
            filename = match.group(2).strip() if match.group(2) else None
            matches.append((match.group(1).lower(), filename))
    if not matches:
        raise ArchiveError("invalid or empty .CHECKSUM sidecar")
    if archive_filename is not None:
        named = [digest for digest, name in matches if name == archive_filename]
        if len(named) == 1:
            return named[0]
        if len(matches) > 1 or matches[0][1] is not None:
            raise ArchiveError("checksum filename is ambiguous or does not match")
    if len(matches) != 1:
        raise ArchiveError("checksum sidecar contains multiple ambiguous hashes")
    return matches[0][0]


def verify_sha256(payload: bytes, expected_hex: str) -> bool:
    if not re.fullmatch(r"[0-9a-fA-F]{64}", expected_hex or ""):
        raise ArchiveError("expected SHA-256 must be 64 hexadecimal characters")
    return hashlib.sha256(payload).hexdigest() == expected_hex.lower()


def _check_timestamp_range(milliseconds: int) -> int:
    try:
        value = _EPOCH + timedelta(milliseconds=milliseconds)
    except OverflowError as exc:
        raise ValueError("timestamp outside supported datetime range") from exc
    if not (_MIN_TIMESTAMP <= value <= _MAX_TIMESTAMP):
        raise ValueError("timestamp outside supported range 2019-01-01..2100-01-01 UTC")
    return milliseconds


def normalize_timestamp(value: Any, unit: str = "ms") -> int:
    """Normalize numeric epochs or ISO text to UTC epoch milliseconds.

    Numeric epochs require an explicit unit (ms or s). ISO timestamps without
    an offset are interpreted as UTC. Sub-millisecond precision and timestamps
    outside 2019-01-01..2100-01-01 UTC are rejected.
    """
    if unit not in {"ms", "s"}:
        raise ValueError("timestamp unit must be 'ms' or 's'")
    if isinstance(value, bool) or value is None:
        raise ValueError("invalid timestamp")
    numeric_text = isinstance(value, str) and re.fullmatch(r"-?\d+(?:\.\d+)?", value.strip())
    if isinstance(value, (int, float, Decimal)) or numeric_text:
        try:
            number = Decimal(str(value).strip())
        except InvalidOperation as exc:
            raise ValueError("invalid numeric timestamp") from exc
        if not number.is_finite():
            raise ValueError("timestamp must be finite")
        milliseconds = number * (Decimal(1) if unit == "ms" else Decimal(1000))
        if milliseconds != milliseconds.to_integral_value():
            raise ValueError("timestamp has sub-millisecond precision")
        return _check_timestamp_range(int(milliseconds))
    if not isinstance(value, str):
        raise ValueError("timestamp must be numeric or ISO text")
    raw = value.strip()
    fraction = re.search(r"[Tt ]\d{2}:\d{2}:\d{2}\.(\d+)", raw)
    if fraction and any(digit != "0" for digit in fraction.group(1)[3:]):
        raise ValueError("ISO timestamp has sub-millisecond precision")
    try:
        parsed = datetime.fromisoformat(raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw)
    except ValueError as exc:
        raise ValueError(f"invalid ISO timestamp: {value}") from exc
    if parsed.microsecond % 1000:
        raise ValueError("ISO timestamp has sub-millisecond precision")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    delta = parsed - _EPOCH
    milliseconds = (delta.days * 86_400_000) + (delta.seconds * 1000) + (delta.microseconds // 1000)
    return _check_timestamp_range(milliseconds)


def _csv_rows(text: str) -> list[list[str]]:
    rows = [
        row for row in csv.reader(io.StringIO(text, newline=""))
        if row and any(cell.strip() for cell in row)
    ]
    if not rows:
        raise SchemaMismatch("empty CSV")
    return rows


def _is_numeric_cell(value: str) -> bool:
    try:
        number = Decimal(value.strip())
    except InvalidOperation:
        return False
    return number.is_finite()


def _canonical_kline_header(header: Sequence[str]) -> tuple[str, ...]:
    if len(header) != 12:
        raise SchemaMismatch(f"kline header requires 12 columns, got {len(header)}")
    normalized = []
    for column in header:
        key = column.strip().lower()
        canonical = _KLINE_HEADER_ALIASES.get(key)
        if canonical is None:
            raise SchemaMismatch(f"unsupported kline header column: {column!r}")
        normalized.append(canonical)
    if len(set(normalized)) != 12 or set(normalized) != set(KLINE_COLUMNS):
        raise SchemaMismatch("kline header has missing, duplicate or unknown columns")
    return tuple(normalized)


def _validate_decimal(value: str, field: str, row_number: int) -> Decimal:
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise SchemaMismatch(f"row {row_number}: invalid decimal {field}") from exc
    if not result.is_finite():
        raise SchemaMismatch(f"row {row_number}: non-finite decimal {field}")
    return result


def parse_csv(
    text: str | bytes,
    dataset: str,
    symbol: str | None = None,
) -> ParsedCSV:
    """Parse supported archive CSV schemas; funding symbol is contextual only."""
    if dataset not in DATASETS:
        raise ValueError(f"unsupported dataset: {dataset}")
    _validate_symbol(symbol)
    if isinstance(text, bytes):
        try:
            text = text.decode("utf-8-sig", "strict")
        except UnicodeDecodeError as exc:
            raise SchemaMismatch("CSV is not valid UTF-8") from exc
    else:
        text = text.lstrip("\ufeff")
    raw = _csv_rows(text)

    if dataset in PRICE_DATASETS:
        header_present = not all(_is_numeric_cell(cell) for cell in raw[0])
        if header_present:
            columns = _canonical_kline_header(raw[0])
        else:
            if len(raw[0]) != 12:
                raise SchemaMismatch(f"price CSV requires 12 columns, got {len(raw[0])}")
            columns = KLINE_COLUMNS
        data = raw[1:] if header_present else raw
    elif dataset == "metrics":
        header = tuple(cell.strip().lower() for cell in raw[0])
        if header != METRICS_COLUMNS:
            raise SchemaMismatch("metrics requires the documented 8-column header")
        header_present = True
        columns = METRICS_COLUMNS
        data = raw[1:]
    else:
        header = tuple(cell.strip().lower() for cell in raw[0])
        if header == FUNDING_COLUMNS:
            header_present = True
            columns = FUNDING_COLUMNS
            data = raw[1:]
        else:
            if not all(_is_numeric_cell(cell) for cell in raw[0]):
                raise SchemaMismatch("funding header must be calc_time,funding_interval_hours,last_funding_rate")
            if len(raw[0]) != 3:
                raise SchemaMismatch("funding CSV requires 3 columns")
            header_present = False
            columns = FUNDING_COLUMNS
            data = raw

    if not data:
        raise SchemaMismatch("CSV has a header but no data rows")

    parsed: list[dict[str, Any]] = []
    for row_number, row in enumerate(data, start=2 if header_present else 1):
        if len(row) != len(columns):
            raise SchemaMismatch(f"row {row_number}: expected {len(columns)} columns, got {len(row)}")
        values = {columns[i]: row[i].strip() for i in range(len(columns))}
        if dataset in PRICE_DATASETS:
            try:
                normalize_timestamp(values["open_time"], "ms")
                normalize_timestamp(values["close_time"], "ms")
            except ValueError as exc:
                raise SchemaMismatch(f"row {row_number}: invalid kline timestamp: {exc}") from exc
            for field in (
                "open", "high", "low", "close", "volume", "quote_asset_volume",
                "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume", "ignore",
            ):
                _validate_decimal(values[field], field, row_number)
            try:
                trades = int(values["number_of_trades"])
            except ValueError as exc:
                raise SchemaMismatch(f"row {row_number}: invalid number_of_trades") from exc
            if trades < 0:
                raise SchemaMismatch(f"row {row_number}: negative number_of_trades")
        elif dataset == "metrics":
            try:
                normalize_timestamp(values["create_time"])
            except ValueError as exc:
                raise SchemaMismatch(f"row {row_number}: invalid create_time: {exc}") from exc
            if values["symbol"] not in ALLOWED_SYMBOLS:
                raise SchemaMismatch(f"row {row_number}: unsupported symbol")
            for field in METRICS_NUMERIC_COLUMNS:
                raw_value = values[field]
                if raw_value == "":
                    if field in METRICS_REQUIRED_COLUMNS:
                        raise SchemaMismatch(
                            f"row {row_number}: required metrics field {field} is empty"
                        )
                    values[field] = None
                else:
                    _validate_decimal(raw_value, field, row_number)
        else:
            try:
                normalize_timestamp(values["calc_time"], "ms")
            except ValueError as exc:
                raise SchemaMismatch(f"row {row_number}: invalid calc_time: {exc}") from exc
            _validate_decimal(values["funding_interval_hours"], "funding_interval_hours", row_number)
            _validate_decimal(values["last_funding_rate"], "last_funding_rate", row_number)
        parsed.append(values)
    return ParsedCSV(dataset, tuple(columns), tuple(parsed), header_present, symbol)


def deduplicate_metrics(
    rows: Iterable[Mapping[str, Any]],
    key_fields: Sequence[str] = ("create_time", "symbol"),
) -> dict[str, Any]:
    """Collapse rows equal across every field (including NULL); quarantine conflicts."""
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        item = dict(row)
        try:
            key = tuple(item[field] for field in key_fields)
        except KeyError as exc:
            raise SchemaMismatch(f"missing metrics key field: {exc.args[0]}") from exc
        grouped[key].append(item)
    kept: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    exact = 0
    for key in sorted(grouped, key=lambda item: tuple(str(value) for value in item)):
        items = grouped[key]
        if all(item == items[0] for item in items[1:]):
            kept.append(items[0])
            exact += len(items) - 1
        else:
            quarantine.extend(items)
    return {
        "rows": tuple(kept),
        "exact_duplicates_collapsed": exact,
        "quarantine": tuple(quarantine),
        "status": "BLOCKED" if quarantine else "OK",
    }


def _decimal(value: Any) -> Decimal:
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"invalid decimal: {value}") from exc
    if not result.is_finite():
        raise ValueError(f"non-finite decimal: {value}")
    return result


def aggregate_ohlcv_1h(
    rows: Iterable[Mapping[str, Any]],
    target_interval_ms: int,
    dataset: str,
) -> tuple[tuple[dict[str, Any], ...], tuple[dict[str, Any], ...]]:
    """Aggregate complete 1h price buckets; return output and discarded gaps."""
    if dataset not in PRICE_DATASETS:
        raise ValueError(f"unsupported price dataset: {dataset}")
    if target_interval_ms not in {4 * 3_600_000, 24 * 3_600_000}:
        raise ValueError("target must be 4h or 1d")
    hour = 3_600_000
    grouped: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
    seen: set[int] = set()
    for row in rows:
        timestamp = normalize_timestamp(row["open_time"], "ms")
        if timestamp % hour:
            raise ArchiveError("1h open_time is not hour-aligned")
        if timestamp in seen:
            raise ArchiveError("duplicate 1h candle")
        seen.add(timestamp)
        grouped[(timestamp // target_interval_ms) * target_interval_ms].append(row)

    expected = target_interval_ms // hour
    output: list[dict[str, Any]] = []
    discarded: list[dict[str, Any]] = []
    for bucket, items in sorted(grouped.items()):
        items.sort(key=lambda row: normalize_timestamp(row["open_time"], "ms"))
        observed = tuple(normalize_timestamp(row["open_time"], "ms") for row in items)
        expected_times = tuple(bucket + index * hour for index in range(expected))
        missing = tuple(value for value in expected_times if value not in set(observed))
        if len(items) != expected or observed != expected_times:
            discarded.append({
                "open_time": bucket,
                "reason": "INCOMPLETE_BUCKET",
                "expected_sample_count": expected,
                "observed_sample_count": len(items),
                "missing_open_times": missing,
            })
            continue

        record: dict[str, Any] = {
            "open_time": bucket,
            "close_time": bucket + target_interval_ms - 1,
            "open": _decimal(items[0]["open"]),
            "high": max(_decimal(row["high"]) for row in items),
            "low": min(_decimal(row["low"]) for row in items),
            "close": _decimal(items[-1]["close"]),
        }
        if dataset == "klines":
            record.update({
                "volume": sum((_decimal(row["volume"]) for row in items), Decimal(0)),
                "quote_asset_volume": sum(
                    (_decimal(row["quote_asset_volume"]) for row in items), Decimal(0)
                ),
                "number_of_trades": sum(int(row["number_of_trades"]) for row in items),
                "taker_buy_base_asset_volume": sum(
                    (_decimal(row["taker_buy_base_asset_volume"]) for row in items), Decimal(0)
                ),
                "taker_buy_quote_asset_volume": sum(
                    (_decimal(row["taker_buy_quote_asset_volume"]) for row in items), Decimal(0)
                ),
            })
        output.append(record)
    return tuple(output), tuple(discarded)


def metrics_column_profile(
    rows: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """Return per-file non-empty counts and FULL/PARTIAL/EMPTY status per column."""
    materialized = tuple(rows)
    row_count = len(materialized)
    fill_counts = {
        field: sum(
            1 for row in materialized
            if row.get(field) is not None and str(row[field]).strip() != ""
        )
        for field in METRICS_COLUMNS
    }
    statuses = {
        field: (
            "FULL" if row_count and fill_counts[field] == row_count
            else "PARTIAL" if fill_counts[field] > 0
            else "EMPTY"
        )
        for field in METRICS_COLUMNS
    }
    availability = {
        field: "UNAVAILABLE" if statuses[field] == "EMPTY" else statuses[field]
        for field in METRICS_COLUMNS
    }
    return {
        "column_profile_row_count": row_count,
        "column_fill_counts": fill_counts,
        "column_status": statuses,
        "column_availability": availability,
    }


def aggregate_metrics_5m(
    rows: Iterable[Mapping[str, Any]],
    target_interval_ms: int,
) -> tuple[tuple[dict[str, Any], ...], tuple[dict[str, Any], ...]]:
    """Aggregate metrics; partial buckets are retained with explicit coverage."""
    if target_interval_ms not in {3_600_000, 4 * 3_600_000, 24 * 3_600_000}:
        raise ValueError("target must be 1h, 4h or 1d")
    expected = target_interval_ms // 300_000
    fields = tuple(METRICS_COLUMNS[2:])
    grouped: dict[tuple[str, int], list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        timestamp = normalize_timestamp(row["create_time"])
        if timestamp % 300_000:
            raise ArchiveError("metrics timestamp is not 5m-aligned")
        bucket = (timestamp // target_interval_ms) * target_interval_ms
        grouped[(str(row["symbol"]), bucket)].append(row)

    output: list[dict[str, Any]] = []
    for (symbol, bucket), items in sorted(grouped.items()):
        items.sort(key=lambda row: normalize_timestamp(row["create_time"]))
        timestamps = [normalize_timestamp(row["create_time"]) for row in items]
        if len(timestamps) != len(set(timestamps)):
            raise ArchiveError("metrics duplicates must be deduplicated first")
        record: dict[str, Any] = {
            "symbol": symbol,
            "open_time": bucket,
            "sample_count": len(items),
            "expected_sample_count": expected,
            "coverage_fraction": Decimal(len(items)) / Decimal(expected),
            "bucket_complete": len(items) == expected,
        }
        for field in fields:
            values = [
                _decimal(row[field])
                for row in items
                if row.get(field) is not None and str(row[field]).strip() != ""
            ]
            column_sample_count = len(values)
            record[field + "_last"] = values[-1] if values else None
            record[field + "_mean"] = (
                sum(values, Decimal(0)) / Decimal(column_sample_count)
                if column_sample_count else None
            )
            record[field + "_sample_count"] = column_sample_count
            record[field + "_coverage_fraction"] = (
                Decimal(column_sample_count) / Decimal(expected)
            )
        output.append(record)
    # Metrics partial buckets remain useful observations; none are discarded.
    return tuple(output), ()


def align_funding_to_candles(
    events: Iterable[Mapping[str, Any]],
    candle_open_times: Iterable[int],
    interval_ms: int,
    symbol: str | None = None,
) -> tuple[dict[str, Any], ...]:
    """Align actual funding events; preserve interval hours and never zero-fill."""
    _validate_symbol(symbol)
    if interval_ms <= 0:
        raise ValueError("interval_ms must be positive")
    grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        timestamp = normalize_timestamp(event["calc_time"], "ms")
        bucket = (timestamp // interval_ms) * interval_ms
        grouped[bucket].append({
            "timestamp": timestamp,
            "funding_interval_hours": _decimal(event["funding_interval_hours"]),
            "last_funding_rate": _decimal(event["last_funding_rate"]),
        })
    output = []
    for candle in sorted(set(int(value) for value in candle_open_times)):
        items = sorted(grouped.get(candle, []), key=lambda item: item["timestamp"])
        record = {
            "open_time": candle,
            "funding_events": tuple(items),
            "last_funding_rate": items[-1]["last_funding_rate"] if items else None,
            "funding_interval_hours": items[-1]["funding_interval_hours"] if items else None,
            "funding_event_count": len(items),
        }
        if symbol is not None:
            record["symbol"] = symbol
        output.append(record)
    return tuple(output)


def validate_manifest(
    manifest: Mapping[str, Any],
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Independent USD-M gate.

    CURRENT: range reaches the latest publishable month and is fresh.
    STALE: range reaches the latest publishable month but is too old.
    DEGRADED: non-blocking partial/pending coverage in a current-range run.
    HISTORICAL_RANGE_COMPLETE: requested_range.to precedes the latest publishable
        month; age against the current clock is informational, not STALE.
    BLOCKED: integrity/schema/universe/timestamp errors or unclassified gaps.
    """
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now_utc must be timezone-aware")
    errors: list[str] = []
    warnings: list[str] = []
    if not isinstance(manifest, Mapping):
        return {"status": "BLOCKED", "errors": ["manifest_not_mapping"]}
    if manifest.get("schema_version") is None:
        errors.append("missing_schema_version")
    if manifest.get("pipeline_version") is None:
        errors.append("missing_pipeline_version")
    requested_range = manifest.get("requested_range")
    requested_from = requested_to = None
    if requested_range is not None:
        if not isinstance(requested_range, Mapping):
            errors.append("invalid_requested_range")
        else:
            try:
                requested_from = _parse_requested_month(requested_range.get("from"))
                requested_to = _parse_requested_month(requested_range.get("to"))
                if requested_from > requested_to:
                    raise ValueError("from is after to")
            except (TypeError, ValueError):
                errors.append("invalid_requested_range")
    latest_publishable_month = _last_publishable_month(now)
    is_historical_range = (
        requested_to is not None
        and latest_publishable_month is not None
        and requested_to < latest_publishable_month
    )
    range_reaches_latest_publishable_month = (
        requested_to is not None
        and latest_publishable_month is not None
        and requested_to >= latest_publishable_month
    )
    if is_historical_range:
        warnings.append(
            "historical_range_ends_before_latest_publishable_month:"
            f"{requested_to:%Y-%m}<{latest_publishable_month:%Y-%m}"
        )
    generated = manifest.get("generated_at_utc")
    try:
        generated_ms = normalize_timestamp(generated)
        if generated_ms > int(now.timestamp() * 1000):
            errors.append("generated_at_in_future")
    except (ValueError, TypeError):
        errors.append("invalid_generated_at_utc")

    symbols = manifest.get("symbols") or manifest.get("universe")
    if not isinstance(symbols, list) or not symbols:
        errors.append("missing_or_invalid_universe")
    elif any(symbol not in ALLOWED_SYMBOLS for symbol in symbols):
        errors.append("unsupported_symbol_in_universe")
    series = manifest.get("series")
    if not isinstance(series, list):
        errors.append("missing_series_list")
        series = []

    ages: list[float] = []
    for index, item in enumerate(series):
        if not isinstance(item, Mapping):
            errors.append(f"series_{index}_invalid_record")
            continue
        if item.get("symbol") not in ALLOWED_SYMBOLS:
            errors.append(f"series_{index}_unsupported_symbol")
        if item.get("status") in {
            "SCHEMA_MISMATCH", "CHECKSUM_MISMATCH", "DUPLICATE_CONFLICT", "BLOCKED",
        }:
            errors.append(f"series_{index}_{str(item.get('status')).lower()}")
        if item.get("source_zip_sha256") and not item.get("checksum_verified", False):
            errors.append(f"series_{index}_unverified_source_hash")
        if item.get("derived_sha256") and not item.get("derived_hash_verified", False):
            errors.append(f"series_{index}_unverified_derived_hash")
        last = item.get("last_closed_timestamp_ms", item.get("last_timestamp_ms"))
        if last is not None:
            try:
                last_ms = normalize_timestamp(last)
                if last_ms > int(now.timestamp() * 1000):
                    errors.append(f"series_{index}_future_timestamp")
                else:
                    ages.append((now.timestamp() * 1000 - last_ms) / 60_000)
            except (ValueError, TypeError):
                errors.append(f"series_{index}_invalid_timestamp")
        column_status = item.get("column_status")
        column_availability = item.get("column_availability")
        if isinstance(column_status, Mapping):
            for column, state in column_status.items():
                if state == "EMPTY":
                    warnings.append(f"series_{index}_column_{column}_unavailable")
                elif state == "PARTIAL":
                    warnings.append(f"series_{index}_column_{column}_partial")
                elif state not in {"FULL", "EMPTY", "PARTIAL"}:
                    errors.append(f"series_{index}_column_{column}_invalid_status")
        if isinstance(column_availability, Mapping):
            for column, state in column_availability.items():
                if state == "UNAVAILABLE":
                    warning = f"series_{index}_column_{column}_unavailable"
                    if warning not in warnings:
                        warnings.append(warning)
                elif state not in {"FULL", "PARTIAL", "UNAVAILABLE"}:
                    errors.append(f"series_{index}_column_{column}_invalid_availability")
        if item.get("unclassified_gaps"):
            errors.append(f"series_{index}_unclassified_gaps")
        if item.get("duplicate_conflicts"):
            errors.append(f"series_{index}_duplicate_conflicts")
        coverage = item.get("coverage_fraction")
        if coverage is not None:
            try:
                if Decimal(str(coverage)) < Decimal(str(item.get("minimum_coverage_fraction", "1"))):
                    errors.append(f"series_{index}_coverage_below_minimum")
            except InvalidOperation:
                errors.append(f"series_{index}_invalid_coverage")

    if errors:
        status = "BLOCKED"
    else:
        max_age = manifest.get("max_data_age_minutes")
        exceeds_max_age = (
            max_age is not None and ages and max(ages) > float(max_age)
        )
        if is_historical_range:
            status = "HISTORICAL_RANGE_COMPLETE"
            if exceeds_max_age:
                warnings.append("historical_range_age_is_not_a_staleness_failure")
            for index, item in enumerate(series):
                if not isinstance(item, Mapping):
                    continue
                item_status = item.get("status")
                if item_status in {"PARTIAL", "DEGRADED", "PENDING_PUBLICATION", "ABSENT_CONFIRMED"}:
                    warnings.append(f"historical_range_series_{index}_{str(item_status).lower()}")
                known_gap_count = item.get("known_gap_count")
                if known_gap_count:
                    warnings.append(f"historical_range_series_{index}_known_gaps:{known_gap_count}")
        elif not range_reaches_latest_publishable_month:
            status = "DEGRADED"
            warnings.append("requested_range_missing_or_does_not_reach_latest_publishable_month")
            if exceeds_max_age:
                warnings.append(
                    "staleness_not_classified_without_range_reaching_latest_publishable_month"
                )
        elif exceeds_max_age:
            status = "STALE"
        elif any(
            item.get("status") in {"PARTIAL", "DEGRADED", "PENDING_PUBLICATION", "ABSENT_CONFIRMED"}
            for item in series if isinstance(item, Mapping)
        ):
            status = "DEGRADED"
        else:
            status = "CURRENT"
    return {
        "status": status,
        "evaluated_at_utc": format_metadata_timestamp(now),
        "generated_at_utc": generated,
        "max_series_age_minutes": max(ages) if ages else None,
        "errors": errors,
        "warnings": warnings,
        "series_count": len(series),
        "requested_range": dict(requested_range) if isinstance(requested_range, Mapping) else None,
        "latest_publishable_month": (
            latest_publishable_month.strftime("%Y-%m") if latest_publishable_month else None
        ),
        "is_historical_range": is_historical_range,
        "range_reaches_latest_publishable_month": range_reaches_latest_publishable_month,
        "status_descriptions": dict(GATE_STATUS_DESCRIPTIONS),
    }


def validate_usdm_manifest(
    manifest: Mapping[str, Any],
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Named entry point for the isolated USD-M manifest/data gate."""
    return validate_manifest(manifest, now_utc)
