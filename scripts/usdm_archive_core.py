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
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Sequence

ALLOWED_SYMBOLS = frozenset({"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"})
PRICE_DATASETS = frozenset({"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"})
DATASETS = PRICE_DATASETS | {"metrics", "fundingRate"}
KLINE_COLUMNS = ("open_time", "open", "high", "low", "close", "volume", "close_time", "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume", "ignore")
METRICS_COLUMNS = ("create_time", "symbol", "sum_open_interest", "sum_open_interest_value", "count_toptrader_long_short_ratio", "sum_toptrader_long_short_ratio", "count_long_short_ratio", "sum_taker_long_short_vol_ratio")
FUNDING_COLUMNS = ("calc_time", "symbol", "funding_rate")


class ArchiveError(ValueError):
    """Archive integrity or temporal invariant failed."""


class SchemaMismatch(ArchiveError):
    """CSV structure differs from the explicitly supported schema."""


@dataclass(frozen=True)
class ParsedCSV:
    dataset: str
    columns: tuple[str, ...]
    rows: tuple[dict[str, str], ...]
    header_present: bool


def archive_key(symbol: str, dataset: str, period: str, when: date, interval: str | None = None) -> str:
    """Return the documented archive object key (not a URL)."""
    if symbol not in ALLOWED_SYMBOLS:
        raise ValueError(f"unsupported USD-M symbol: {symbol}")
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
    matches = []
    for line in text.splitlines():
        match = re.fullmatch(r"\\s*([0-9a-fA-F]{64})(?:\\s+\\*?(.+?))?\\s*", line)
        if match:
            matches.append((match.group(1).lower(), match.group(2)))
    if not matches:
        raise ArchiveError("invalid or empty .CHECKSUM sidecar")
    if archive_filename:
        named = [digest for digest, name in matches if name and name.strip() == archive_filename]
        if len(named) == 1:
            return named[0]
        if len(matches) > 1:
            raise ArchiveError("checksum filename is ambiguous or absent")
    if len(matches) != 1:
        raise ArchiveError("checksum sidecar contains multiple ambiguous hashes")
    return matches[0][0]


def verify_sha256(payload: bytes, expected_hex: str) -> bool:
    if not re.fullmatch(r"[0-9a-fA-F]{64}", expected_hex or ""):
        raise ArchiveError("expected SHA-256 must be 64 hexadecimal characters")
    return hashlib.sha256(payload).hexdigest() == expected_hex.lower()


def normalize_timestamp(value: Any, unit: str = "ms") -> int:
    """Normalize numeric epoch or ISO text to UTC epoch milliseconds.

    Numeric epochs require an explicit unit (ms or s); ISO strings are parsed
    as UTC when naive. Reject ambiguous units and sub-millisecond precision.
    """
    if unit not in {"ms", "s"}:
        raise ValueError("timestamp unit must be 'ms' or 's'")
    if isinstance(value, bool) or value is None:
        raise ValueError("invalid timestamp")
    numeric_text = isinstance(value, str) and re.fullmatch(r"-?\\d+(?:\\.\\d+)?", value.strip())
    if isinstance(value, (int, Decimal)) or numeric_text:
        try:
            number = Decimal(str(value).strip())
        except InvalidOperation as exc:
            raise ValueError("invalid numeric timestamp") from exc
        ms = number * (Decimal(1) if unit == "ms" else Decimal(1000))
        if ms != ms.to_integral_value():
            raise ValueError("timestamp has sub-millisecond precision")
        result = int(ms)
        if result < 0:
            raise ValueError("timestamp before Unix epoch is unsupported")
        return result
    if not isinstance(value, str):
        raise ValueError("timestamp must be numeric or ISO text")
    raw = value.strip()
    try:
        parsed = datetime.fromisoformat(raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw)
    except ValueError as exc:
        raise ValueError(f"invalid ISO timestamp: {value}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    epoch_ms = Decimal(str(parsed.timestamp())) * Decimal(1000)
    return int(epoch_ms.to_integral_value())


def _csv_rows(text: str) -> list[list[str]]:
    rows = [row for row in csv.reader(io.StringIO(text, newline="")) if row and any(cell.strip() for cell in row)]
    if not rows:
        raise SchemaMismatch("empty CSV")
    return rows


def parse_csv(text: str | bytes, dataset: str) -> ParsedCSV:
    """Parse one of the explicitly supported USD-M archive CSV schemas."""
    if dataset not in DATASETS:
        raise ValueError(f"unsupported dataset: {dataset}")
    if isinstance(text, bytes):
        text = text.decode("utf-8-sig", "strict")
    else:
        text = text.lstrip("\\ufeff")
    raw = _csv_rows(text)
    expected = KLINE_COLUMNS if dataset in PRICE_DATASETS else METRICS_COLUMNS if dataset == "metrics" else FUNDING_COLUMNS
    first = tuple(cell.strip().lower() for cell in raw[0])
    header = first == expected
    if dataset == "metrics" and not header:
        raise SchemaMismatch("metrics requires the documented 8-column header")
    if dataset == "fundingRate" and not header and len(raw[0]) != 3:
        raise SchemaMismatch("funding requires 3 columns")
    if dataset in PRICE_DATASETS and not header and len(raw[0]) != 12:
        raise SchemaMismatch(f"price CSV requires 12 columns, got {len(raw[0])}")
    columns = expected
    data = raw[1:] if header else raw
    parsed = []
    for number, row in enumerate(data, start=2 if header else 1):
        if len(row) != len(columns):
            raise SchemaMismatch(f"row {number}: expected {len(columns)} columns, got {len(row)}")
        values = {columns[i]: row[i].strip() for i in range(len(columns))}
        if dataset in PRICE_DATASETS:
            normalize_timestamp(values["open_time"], "ms")
            normalize_timestamp(values["close_time"], "ms")
            numeric = ("open", "high", "low", "close", "volume", "quote_asset_volume", "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume")
            for field in numeric:
                try:
                    Decimal(values[field])
                except InvalidOperation as exc:
                    raise SchemaMismatch(f"row {number}: invalid decimal {field}") from exc
            try:
                int(values["number_of_trades"])
            except ValueError as exc:
                raise SchemaMismatch(f"row {number}: invalid number_of_trades") from exc
        elif dataset == "metrics":
            normalize_timestamp(values["create_time"], "ms")
            if values["symbol"] not in ALLOWED_SYMBOLS:
                raise SchemaMismatch(f"row {number}: unsupported symbol")
            for field in METRICS_COLUMNS[2:]:
                try:
                    Decimal(values[field])
                except InvalidOperation as exc:
                    raise SchemaMismatch(f"row {number}: invalid decimal {field}") from exc
        else:
            normalize_timestamp(values["calc_time"], "ms")
            if values["symbol"] not in ALLOWED_SYMBOLS:
                raise SchemaMismatch(f"row {number}: unsupported symbol")
            try:
                Decimal(values["funding_rate"])
            except InvalidOperation as exc:
                raise SchemaMismatch(f"row {number}: invalid funding_rate") from exc
        parsed.append(values)
    return ParsedCSV(dataset, tuple(columns), tuple(parsed), header)


def deduplicate_metrics(rows: Iterable[Mapping[str, Any]], key_fields: Sequence[str] = ("create_time", "symbol")) -> dict[str, Any]:
    """Collapse identical duplicate keys; quarantine every row in conflicts."""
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
        distinct = {json.dumps(item, sort_keys=True, separators=(",", ":"), default=str) for item in items}
        if len(distinct) == 1:
            kept.append(items[0])
            exact += len(items) - 1
        else:
            quarantine.extend(items)
    return {"rows": tuple(kept), "exact_duplicates_collapsed": exact,
            "quarantine": tuple(quarantine), "status": "BLOCKED" if quarantine else "OK"}


def _decimal(value: Any) -> Decimal:
    try:
        return value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"invalid decimal: {value}") from exc


def aggregate_ohlcv_1h(rows: Iterable[Mapping[str, Any]], target_interval_ms: int) -> tuple[dict[str, Any], ...]:
    """Aggregate complete UTC 1h buckets to 4h or 1d; discard incomplete buckets."""
    if target_interval_ms not in {4 * 3_600_000, 24 * 3_600_000}:
        raise ValueError("target must be 4h or 1d")
    hour = 3_600_000
    grouped: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
    seen = set()
    for row in rows:
        timestamp = normalize_timestamp(row["open_time"], "ms")
        if timestamp % hour:
            raise ArchiveError("1h open_time is not hour-aligned")
        if timestamp in seen:
            raise ArchiveError("duplicate 1h candle")
        seen.add(timestamp)
        grouped[(timestamp // target_interval_ms) * target_interval_ms].append(row)
    expected = target_interval_ms // hour
    result = []
    for bucket, items in sorted(grouped.items()):
        items.sort(key=lambda row: normalize_timestamp(row["open_time"], "ms"))
        timestamps = [normalize_timestamp(row["open_time"], "ms") for row in items]
        if len(items) != expected or timestamps != [bucket + i * hour for i in range(expected)]:
            continue
        result.append({
            "open_time": bucket, "close_time": bucket + target_interval_ms - 1,
            "open": _decimal(items[0]["open"]), "high": max(_decimal(row["high"]) for row in items),
            "low": min(_decimal(row["low"]) for row in items), "close": _decimal(items[-1]["close"]),
            "volume": sum((_decimal(row["volume"]) for row in items), Decimal(0)),
            "quote_asset_volume": sum((_decimal(row["quote_asset_volume"]) for row in items), Decimal(0)),
            "number_of_trades": sum(int(row["number_of_trades"]) for row in items),
            "taker_buy_base_asset_volume": sum((_decimal(row["taker_buy_base_asset_volume"]) for row in items), Decimal(0)),
            "taker_buy_quote_asset_volume": sum((_decimal(row["taker_buy_quote_asset_volume"]) for row in items), Decimal(0)),
        })
    return tuple(result)


def aggregate_metrics_5m(rows: Iterable[Mapping[str, Any]], target_interval_ms: int) -> tuple[dict[str, Any], ...]:
    if target_interval_ms not in {3_600_000, 4 * 3_600_000, 24 * 3_600_000}:
        raise ValueError("target must be 1h, 4h or 1d")
    expected = target_interval_ms // 300_000
    fields = tuple(METRICS_COLUMNS[2:])
    grouped: dict[tuple[str, int], list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        timestamp = normalize_timestamp(row["create_time"], "ms")
        if timestamp % 300_000:
            raise ArchiveError("metrics timestamp is not 5m-aligned")
        bucket = (timestamp // target_interval_ms) * target_interval_ms
        grouped[(str(row["symbol"]), bucket)].append(row)
    output = []
    for (symbol, bucket), items in sorted(grouped.items()):
        timestamps = [normalize_timestamp(row["create_time"], "ms") for row in items]
        if len(timestamps) != len(set(timestamps)):
            raise ArchiveError("metrics duplicates must be deduplicated first")
        record: dict[str, Any] = {"symbol": symbol, "open_time": bucket, "sample_count": len(items),
            "expected_sample_count": expected, "coverage_fraction": Decimal(len(items)) / Decimal(expected)}
        for field in fields:
            values = [_decimal(row[field]) for row in items]
            record[field + "_last"] = values[-1]
            record[field + "_mean"] = sum(values, Decimal(0)) / Decimal(len(values))
        output.append(record)
    return tuple(output)


def align_funding_to_candles(events: Iterable[Mapping[str, Any]], candle_open_times: Iterable[int], interval_ms: int) -> tuple[dict[str, Any], ...]:
    """Align actual funding events to candle buckets; empty buckets remain None."""
    if interval_ms <= 0:
        raise ValueError("interval_ms must be positive")
    grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        timestamp = normalize_timestamp(event["calc_time"], "ms")
        bucket = (timestamp // interval_ms) * interval_ms
        grouped[bucket].append({"timestamp": timestamp, "funding_rate": _decimal(event["funding_rate"])})
    output = []
    for candle in sorted(set(int(value) for value in candle_open_times)):
        items = sorted(grouped.get(candle, []), key=lambda item: item["timestamp"])
        output.append({"open_time": candle, "funding_events": tuple(items),
            "funding_rate": items[-1]["funding_rate"] if items else None, "funding_event_count": len(items)})
    return tuple(output)


def validate_manifest(manifest: Mapping[str, Any], now_utc: datetime | None = None) -> dict[str, Any]:
    """Independent USD-M gate with CURRENT, STALE, DEGRADED and BLOCKED states."""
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
    generated = manifest.get("generated_at_utc")
    try:
        normalize_timestamp(generated, "ms")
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
    ages = []
    for index, item in enumerate(series):
        if not isinstance(item, Mapping):
            errors.append(f"series_{index}_invalid_record")
            continue
        if item.get("symbol") not in ALLOWED_SYMBOLS:
            errors.append(f"series_{index}_unsupported_symbol")
        if item.get("status") in {"SCHEMA_MISMATCH", "CHECKSUM_MISMATCH", "DUPLICATE_CONFLICT", "BLOCKED"}:
            errors.append(f"series_{index}_{str(item.get('status')).lower()}")
        if item.get("source_zip_sha256") and not item.get("checksum_verified", False):
            errors.append(f"series_{index}_unverified_source_hash")
        if item.get("derived_sha256") and not item.get("derived_hash_verified", False):
            errors.append(f"series_{index}_unverified_derived_hash")
        last = item.get("last_closed_timestamp_ms", item.get("last_timestamp_ms"))
        if last is not None:
            try:
                last_ms = normalize_timestamp(last, "ms")
                if last_ms > int(now.timestamp() * 1000):
                    errors.append(f"series_{index}_future_timestamp")
                else:
                    ages.append((now.timestamp() * 1000 - last_ms) / 60_000)
            except (ValueError, TypeError):
                errors.append(f"series_{index}_invalid_timestamp")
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
        if max_age is not None and ages and max(ages) > float(max_age):
            status = "STALE"
        elif any(item.get("status") in {"PARTIAL", "DEGRADED", "PENDING_PUBLICATION", "ABSENT_CONFIRMED"} for item in series if isinstance(item, Mapping)):
            status = "DEGRADED"
        else:
            status = "CURRENT"
    return {"status": status, "evaluated_at_utc": now.astimezone(timezone.utc).isoformat(),
            "generated_at_utc": generated, "max_series_age_minutes": max(ages) if ages else None,
            "errors": errors, "warnings": warnings, "series_count": len(series)}


def validate_usdm_manifest(manifest: Mapping[str, Any], now_utc: datetime | None = None) -> dict[str, Any]:
    """Named entry point for the isolated USD-M manifest/data gate."""
    return validate_manifest(manifest, now_utc)
