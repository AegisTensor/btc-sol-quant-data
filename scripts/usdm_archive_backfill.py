"""Local, resumable USD-M Binance archive backfill.

Termux test range:
    pkg update && pkg install python
    cd btc-sol-quant-data
    python scripts/usdm_archive_backfill.py --backfill --symbol BTCUSDT --from 2023-01 --to 2023-03 --output-dir ./market-data-futures

Rerun the same command to resume. Public GET requests are made only to
data.binance.vision. No trading endpoints, credentials, workflows, Git pushes,
ZIP persistence, or raw 5m metrics output are used.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import zipfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

import usdm_archive_core as core
import usdm_archive_fetch as fetch

PIPELINE_VERSION = "usdm_archive_backfill/1.2"
CHECKPOINT_SCHEMA_VERSION = 3
ROOT = "data/futures/um"
MANIFEST_PATH = f"{ROOT}/manifest.json"
CHECKPOINT_PATH = "state/usdm_ingestion_checkpoint.json"
SUMMARY_PATH = "reports/futures_um_ingestion_summary.json"
GATE_JSON_PATH = "reports/futures_um_data_status.json"
GATE_MD_PATH = "reports/futures_um_data_status.md"
ARBITRATION_REPORT_PATH = "reports/futures_um_arbitration_{symbol}.json"
METRICS_PROFILE_REPORT_PATH = "reports/futures_um_metrics_column_profiles_{symbol}.json"
ARBITRATION_INPUTS_PATH = "state/usdm_arbitration_inputs_{symbol}.json"

PRICE_FAMILIES = tuple(fetch.PRICE_FAMILIES)
PRICE_OUTPUT_DIRS = {
    "klines": "klines",
    "markPriceKlines": "mark_price_klines",
    "indexPriceKlines": "index_price_klines",
    "premiumIndexKlines": "premium_index_klines",
}
PRICE_FIELDS = ("open_time", "open", "high", "low", "close")
KLINE_FIELDS = tuple(core.KLINE_COLUMNS)
KLINE_DERIVED_FIELDS = (
    "open_time", "close_time", "open", "high", "low", "close", "volume",
    "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
)
METRICS_FIELDS = (
    "symbol", "open_time", "sample_count", "expected_sample_count",
    "coverage_fraction", "bucket_complete",
) + tuple(
    f"{field}_{suffix}"
    for field in core.METRICS_COLUMNS[2:]
    for suffix in ("last", "mean", "sample_count", "coverage_fraction")
)
FUNDING_EVENT_FIELDS = tuple(core.FUNDING_COLUMNS)
FUNDING_AGG_FIELDS = (
    "open_time", "funding_event_count", "funding_interval_hours_last",
    "funding_rate_last", "funding_rate_mean", "funding_rate_sum_simple",
    "last_funding_event_time", "next_event_unknown",
)
DAILY_PUBLICATION_DELAY_HOURS = 72
MONTHLY_PUBLICATION_MARGIN_HOURS = 24
REFERENCE_TOLERANCE_PCT = 1.0
ARCHIVE_ANOMALY_THRESHOLD_PCT = 2.0
REFERENCE_LARGE_DEVIATION_THRESHOLD_PCT = 10.0
DAILY_GAP_FILL_CONTINUITY_TOLERANCE_PCT = ARCHIVE_ANOMALY_THRESHOLD_PCT
DAILY_GAP_FILL_PREMIUM_ABS_TOLERANCE = 0.005
SEARCH_FLOOR = date(2019, 1, 1)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
NUMERIC_TIMESTAMP = re.compile(r"^-?\d+(?:\.\d+)?$")


class BackfillError(RuntimeError):
    pass


class BackfillIntegrityError(BackfillError):
    pass


class BackfillPlanError(BackfillError):
    pass


@dataclass(frozen=True)
class BackfillLimits:
    max_requests: int = fetch.MAX_REQUESTS_HARD_CAP
    deadline_seconds: float = fetch.MAX_DEADLINE_HARD_CAP_SECONDS
    request_interval_seconds: float = 1.0
    timeout_seconds: float = fetch.MAX_TIMEOUT_HARD_CAP_SECONDS
    max_zip_bytes: int = fetch.MAX_ZIP_HARD_CAP_BYTES
    max_csv_bytes: int = fetch.DEFAULT_MAX_CSV_BYTES
    max_redirects: int = 5
    daily_gap_fill_continuity_tolerance_pct: float = DAILY_GAP_FILL_CONTINUITY_TOLERANCE_PCT
    daily_gap_fill_premium_abs_tolerance: float = DAILY_GAP_FILL_PREMIUM_ABS_TOLERANCE

    def __post_init__(self) -> None:
        tolerance = Decimal(str(self.daily_gap_fill_continuity_tolerance_pct))
        if not tolerance.is_finite() or tolerance < 0 or tolerance > 100:
            raise ValueError("daily gap-fill continuity tolerance must be finite and in 0..100 percent")
        premium_tolerance = Decimal(str(self.daily_gap_fill_premium_abs_tolerance))
        if not premium_tolerance.is_finite() or premium_tolerance < 0:
            raise ValueError("premium absolute continuity tolerance must be finite and non-negative")

    def as_fetch_limits(self) -> fetch.FetchLimits:
        return fetch.FetchLimits(
            max_requests=self.max_requests,
            deadline_seconds=self.deadline_seconds,
            request_interval_seconds=self.request_interval_seconds,
            timeout_seconds=self.timeout_seconds,
            max_zip_bytes=self.max_zip_bytes,
            max_csv_bytes=self.max_csv_bytes,
            max_redirects=self.max_redirects,
        )


def parse_month(value: str) -> date:
    if not re.fullmatch(r"\d{4}-\d{2}", value):
        raise argparse.ArgumentTypeError("expected YYYY-MM")
    year, month = map(int, value.split("-"))
    if not 1 <= month <= 12:
        raise argparse.ArgumentTypeError("expected YYYY-MM")
    return date(year, month, 1)


def _month_index(value: date) -> int:
    return value.year * 12 + value.month - 1


def _month(index: int) -> date:
    return date(index // 12, index % 12 + 1, 1)


def add_months(value: date, count: int) -> date:
    return _month(_month_index(value) + count)


def iter_months(first: date, last: date) -> tuple[date, ...]:
    if first.day != 1 or last.day != 1 or first > last:
        raise ValueError("invalid month range")
    return tuple(_month(i) for i in range(_month_index(first), _month_index(last) + 1))


def _month_days(value: date) -> int:
    return (add_months(value, 1) - value).days


def _first_monday(value: date) -> date:
    first = date(value.year, value.month, 1)
    return first + timedelta(days=(7 - first.weekday()) % 7)


def _monthly_ready(month: date, now: datetime) -> bool:
    next_month = add_months(month, 1)
    published_after = _first_monday(next_month) + timedelta(hours=MONTHLY_PUBLICATION_MARGIN_HOURS)
    ready_at = datetime.combine(published_after, time.min, tzinfo=timezone.utc)
    return now.astimezone(timezone.utc) >= ready_at


def _daily_ready(day: date, now: datetime) -> bool:
    closed = datetime.combine(day + timedelta(days=1), time.min, tzinfo=timezone.utc)
    return now.astimezone(timezone.utc) >= closed + timedelta(hours=DAILY_PUBLICATION_DELAY_HOURS)


def _last_publishable_month(now: datetime) -> date:
    value = add_months(date(now.year, now.month, 1), -1)
    while value >= SEARCH_FLOOR and not _monthly_ready(value, now):
        value = add_months(value, -1)
    return value


def _sample_month(first: date, last: date, now: datetime) -> date | None:
    current = date(now.year, now.month, 1)
    closed = [m for m in iter_months(first, last) if m < current and _monthly_ready(m, now)]
    return closed[len(closed) // 2] if closed else None


def build_backfill_plan(
    symbol: str, first: date, last: date, now: datetime,
) -> tuple[tuple[fetch.ObjectSpec, ...], list[dict[str, Any]], date | None]:
    """Monthly 1h price/funding; daily metrics and current-month prices."""
    if symbol not in core.ALLOWED_SYMBOLS:
        raise ValueError(f"unsupported USD-M symbol: {symbol}")
    if last > date(now.year, now.month, 1):
        raise ValueError("to month is later than current UTC month")
    months = iter_months(first, last)
    current = date(now.year, now.month, 1)
    plan: list[fetch.ObjectSpec] = []
    pending: list[dict[str, Any]] = []

    for month in months:
        if month < current:
            if _monthly_ready(month, now):
                for dataset in PRICE_FAMILIES:
                    plan.append(fetch.ObjectSpec(symbol, dataset, "monthly", month, "1h", "primary_1h"))
                plan.append(fetch.ObjectSpec(symbol, "fundingRate", "monthly", month, None, "funding_events"))
            else:
                for dataset in (*PRICE_FAMILIES, "fundingRate"):
                    pending.append({
                        "symbol": symbol, "dataset": dataset, "period_start": month.isoformat(),
                        "period": "monthly", "status": "PENDING_PUBLICATION",
                        "reason": "MONTHLY_PUBLICATION_WINDOW",
                    })
        else:
            for day_number in range(1, min(_month_days(month), now.day) + 1):
                day = date(month.year, month.month, day_number)
                if _daily_ready(day, now):
                    for dataset in PRICE_FAMILIES:
                        plan.append(fetch.ObjectSpec(symbol, dataset, "daily", day, "1h", "primary_1h"))
                else:
                    for dataset in PRICE_FAMILIES:
                        pending.append({
                            "symbol": symbol, "dataset": dataset, "period_start": day.isoformat(),
                            "period": "daily", "status": "PENDING_PUBLICATION",
                            "reason": "DAILY_72H_PUBLICATION_WINDOW",
                        })

        # Metrics is always daily, including the current month, never raw-published.
        days = _month_days(month) if month < current else min(_month_days(month), now.day)
        for day_number in range(1, days + 1):
            day = date(month.year, month.month, day_number)
            if _daily_ready(day, now):
                plan.append(fetch.ObjectSpec(symbol, "metrics", "daily", day, None, "metrics_5m"))
            else:
                pending.append({
                    "symbol": symbol, "dataset": "metrics", "period_start": day.isoformat(),
                    "period": "daily", "status": "PENDING_PUBLICATION",
                    "reason": "DAILY_72H_PUBLICATION_WINDOW",
                })

    sample = _sample_month(first, last, now)
    if sample is not None:
        for dataset in PRICE_FAMILIES:
            for interval in ("4h", "1d"):
                plan.append(fetch.ObjectSpec(
                    symbol, dataset, "monthly", sample, interval, f"direct_validation_{interval}"
                ))

    order = {name: i for i, name in enumerate((
        "klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines",
        "fundingRate", "metrics",
    ))}
    plan.sort(key=lambda x: (x.when, order[x.dataset], x.period, x.interval or "", x.role))
    keys = [item.key for item in plan]
    if len(keys) != len(set(keys)):
        raise BackfillPlanError("duplicate keys in backfill plan")
    return tuple(plan), pending, sample


def _timestamp(value: Any) -> tuple[int, str]:
    raw = str(value).strip()
    if NUMERIC_TIMESTAMP.fullmatch(raw):
        number = Decimal(raw)
        magnitude = abs(number)
        if magnitude >= Decimal("100000000000"):
            unit = "ms"
        elif Decimal("1000000000") <= magnitude < Decimal("10000000000"):
            unit = "s"
        else:
            raise BackfillIntegrityError(f"ambiguous timestamp magnitude: {raw}")
        return core.normalize_timestamp(raw, unit), unit
    try:
        return core.normalize_timestamp(raw), "iso8601_utc"
    except ValueError as exc:
        raise BackfillIntegrityError(f"invalid timestamp: {raw}") from exc


def _csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return "0" if value == 0 else format(value.normalize(), "f")
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _csv_bytes(rows: Iterable[Sequence[Any]]) -> bytes:
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    for row in rows:
        writer.writerow([_csv_value(item) for item in row])
    return stream.getvalue().encode("utf-8")


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _metrics_payload(payload: bytes, symbol: str) -> tuple[core.ParsedCSV, dict[str, Any]]:
    try:
        text = payload.decode("utf-8-sig", "strict")
    except UnicodeDecodeError as exc:
        raise BackfillIntegrityError("metrics CSV is not UTF-8") from exc
    raw = [row for row in csv.reader(io.StringIO(text, newline=""))
           if row and any(cell.strip() for cell in row)]
    if not raw or tuple(c.strip().lower() for c in raw[0]) != core.METRICS_COLUMNS:
        raise BackfillIntegrityError("metrics header/schema mismatch")
    units: set[str] = set()
    canonical = [list(core.METRICS_COLUMNS)]
    for number, row in enumerate(raw[1:], 2):
        if len(row) != len(core.METRICS_COLUMNS):
            raise BackfillIntegrityError(f"metrics row {number}: wrong column count")
        timestamp, unit = _timestamp(row[0])
        units.add(unit)
        if row[1].strip() != symbol:
            raise BackfillIntegrityError(f"metrics row {number}: symbol mismatch")
        canonical.append([str(timestamp)] + [cell.strip() for cell in row[1:]])
    if len(units) != 1 or len(canonical) == 1:
        raise BackfillIntegrityError("metrics timestamp unit inconsistent or file empty")
    parsed = core.parse_csv(_csv_bytes(canonical), "metrics", symbol)
    before = parsed.rows
    dedup = core.deduplicate_metrics(before)
    if dedup["status"] != "OK":
        raise BackfillIntegrityError("CONFLICTING_DUPLICATE in metrics")
    rows = tuple(dedup["rows"])
    normalized = core.ParsedCSV("metrics", parsed.columns, rows, True, symbol)
    duplicate_keys: dict[tuple[str, str], int] = defaultdict(int)
    for row in before:
        duplicate_keys[(str(row["symbol"]), str(row["create_time"]))] += 1
    diagnostics = {
        "source_timestamp_unit": next(iter(units)),
        "row_count_before_dedup": len(before),
        "row_count_after_dedup": len(rows),
        "duplicate_exact_count": dedup["exact_duplicates_collapsed"],
        "duplicate_keys": [
            {"symbol": key[0], "create_time": key[1]}
            for key, count in sorted(duplicate_keys.items()) if count > 1
        ][:50],
        "input_rows_sha256": _sha(_csv_bytes(canonical)),
        "deduplicated_rows_sha256": _sha(_csv_bytes([
            [row[field] for field in core.METRICS_COLUMNS] for row in rows
        ])),
        **core.metrics_column_profile(rows),
    }
    return normalized, diagnostics


def _funding_payload(payload: bytes, symbol: str) -> tuple[core.ParsedCSV, dict[str, Any]]:
    try:
        text = payload.decode("utf-8-sig", "strict")
    except UnicodeDecodeError as exc:
        raise BackfillIntegrityError("funding CSV is not UTF-8") from exc
    raw = [row for row in csv.reader(io.StringIO(text, newline=""))
           if row and any(cell.strip() for cell in row)]
    if not raw:
        raise BackfillIntegrityError("empty funding CSV")
    has_header = tuple(c.strip().lower() for c in raw[0]) == tuple(core.FUNDING_COLUMNS)
    data = raw[1:] if has_header else raw
    units: set[str] = set()
    canonical = [list(core.FUNDING_COLUMNS)]
    for number, row in enumerate(data, 2 if has_header else 1):
        if len(row) != 3:
            raise BackfillIntegrityError(f"funding row {number}: wrong column count")
        timestamp, unit = _timestamp(row[0])
        units.add(unit)
        canonical.append([str(timestamp), row[1].strip(), row[2].strip()])
    if len(units) != 1 or len(canonical) == 1:
        raise BackfillIntegrityError("funding timestamp unit inconsistent or file empty")
    parsed = core.parse_csv(_csv_bytes(canonical), "fundingRate", symbol)
    by_time: dict[int, dict[str, Any]] = {}
    duplicates = 0
    for row in parsed.rows:
        timestamp = core.normalize_timestamp(row["calc_time"], "ms")
        item = {
            "calc_time": timestamp,
            "funding_interval_hours": _csv_value(Decimal(str(row["funding_interval_hours"]))),
            "last_funding_rate": _csv_value(Decimal(str(row["last_funding_rate"]))),
        }
        previous = by_time.get(timestamp)
        if previous is not None and previous != item:
            raise BackfillIntegrityError("CONFLICTING_DUPLICATE in funding events")
        duplicates += int(previous is not None)
        by_time[timestamp] = item
    rows = tuple(by_time[key] for key in sorted(by_time))
    normalized = core.ParsedCSV("fundingRate", tuple(core.FUNDING_COLUMNS), rows, True, symbol)
    return normalized, {
        "source_timestamp_unit": next(iter(units)),
        "row_count_before_dedup": len(parsed.rows),
        "row_count_after_dedup": len(rows),
        "duplicate_exact_count": duplicates,
    }


def _zip_csv(payload: bytes, max_csv: int) -> tuple[str, bytes]:
    try:
        with zipfile.ZipFile(io.BytesIO(payload), "r") as archive:
            bad = archive.testzip()
            if bad:
                raise BackfillIntegrityError(f"ZIP CRC error: {bad}")
            members = [item for item in archive.infolist()
                       if not item.is_dir() and item.filename.lower().endswith(".csv")]
            if len(members) != 1:
                raise BackfillIntegrityError(f"ZIP must contain one CSV, found {len(members)}")
            member = members[0]
            if member.file_size > max_csv:
                raise fetch.PayloadTooLarge("uncompressed CSV exceeds configured cap")
            with archive.open(member) as stream:
                raw = stream.read(max_csv + 1)
            if len(raw) > max_csv:
                raise fetch.PayloadTooLarge("uncompressed CSV exceeds configured cap")
            return member.filename, raw
    except zipfile.BadZipFile as exc:
        raise BackfillIntegrityError(f"ZIP_INVALID: {exc}") from exc


def _spec_from_json(item: Mapping[str, Any]) -> fetch.ObjectSpec:
    return fetch.ObjectSpec(
        str(item["symbol"]), str(item["dataset"]), str(item["period"]),
        date.fromisoformat(str(item["when"])), item.get("interval"), str(item["role"]),
    )


def _probe(
    spec: fetch.ObjectSpec, client: fetch.ArchiveHTTPClient,
    cache: dict[str, dict[str, Any]], evidence: list[dict[str, Any]],
    wall_clock: Callable[[], datetime],
) -> dict[str, Any]:
    if spec.key in cache:
        return cache[spec.key]
    response = client.get(spec.checksum_url, max_bytes=fetch.CHECKSUM_MAX_BYTES)
    observed_at = core.format_metadata_timestamp(wall_clock())
    if response.status == 404:
        result = {"http_status": 404, "status": "ABSENT_404", "checksum_expected_sha256": None}
    elif response.status == 200:
        try:
            expected = core.parse_checksum(response.body, spec.filename)
        except (core.ArchiveError, UnicodeDecodeError) as exc:
            raise BackfillIntegrityError(f"invalid checksum sidecar {spec.key}: {exc}") from exc
        result = {"http_status": 200, "status": "CHECKSUM_OK", "checksum_expected_sha256": expected}
    elif response.status == 429 or 500 <= response.status <= 599:
        raise fetch.RetryableStop(f"checksum HTTP {response.status}")
    elif response.status in (403, 451):
        raise fetch.HostStop(f"archive host refused checksum HTTP {response.status}")
    else:
        raise fetch.TransportFailure(f"checksum HTTP {response.status}")
    cache[spec.key] = result
    evidence.append({
        "object_key": spec.key, "dataset": spec.dataset,
        "period": spec.period, "period_start": spec.when.isoformat(),
        "url": spec.checksum_url, "http_status": response.status,
        "status": result["status"], "observed_at_utc": observed_at,
    })
    return result


def discover_klines_bounds(
    symbol: str, anchor_month: date, latest_scope_month: date,
    client: fetch.ArchiveHTTPClient, *,
    wall_clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    probe_cache: dict[str, dict[str, Any]] | None = None,
    probes: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Exponential gallop and binary refinement, only monthly contract klines 1h."""
    cache = probe_cache if probe_cache is not None else {}
    evidence = probes if probes is not None else []
    if symbol not in core.ALLOWED_SYMBOLS or anchor_month > latest_scope_month:
        raise ValueError("invalid boundary search scope")
    anchor = max(SEARCH_FLOOR, min(anchor_month, latest_scope_month))
    start_evidence = len(evidence)

    def exists(month: date) -> bool:
        spec = fetch.ObjectSpec(symbol, "klines", "monthly", month, "1h", "boundary_probe")
        return _probe(spec, client, cache, evidence, wall_clock)["http_status"] == 200

    found: date | None = None
    for candidate in dict.fromkeys((anchor, latest_scope_month, SEARCH_FLOOR)):
        if SEARCH_FLOOR <= candidate <= latest_scope_month and exists(candidate):
            found = candidate
            break
    common = {
        "granularity": "monthly",
        "source": "data.binance.vision monthly klines 1h .CHECKSUM",
        "scope_start_month": SEARCH_FLOOR.strftime("%Y-%m"),
        "scope_end_month": latest_scope_month.strftime("%Y-%m"),
    }
    if found is None:
        return {
            **common, "first_available_month": None, "last_available_month": None,
            "first_confidence": "NO_PRESENT_ANCHOR", "last_confidence": "NO_PRESENT_ANCHOR",
            "probes": evidence[start_evidence:],
        }

    # Backward exponential search.
    present = found
    absent: date | None = None
    step = 1
    while present > SEARCH_FLOOR:
        candidate = _month(max(_month_index(SEARCH_FLOOR), _month_index(found) - step))
        if exists(candidate):
            present = candidate
            if candidate == SEARCH_FLOOR:
                break
            step *= 2
        else:
            absent = candidate
            break
    if absent is None:
        first, first_conf = present, "SEARCH_SCOPE_START_PRESENT"
    else:
        low, high = _month_index(absent), _month_index(present)
        while high - low > 1:
            middle = (low + high) // 2
            if exists(_month(middle)):
                high = middle
            else:
                low = middle
        first, first_conf = _month(high), "EXACT_MONTHLY_BOUNDARY"

    # Forward exponential search within the publishable closed-month scope.
    present = found
    absent = None
    step = 1
    while present < latest_scope_month:
        candidate = _month(min(_month_index(latest_scope_month), _month_index(found) + step))
        if exists(candidate):
            present = candidate
            if candidate == latest_scope_month:
                break
            step *= 2
        else:
            absent = candidate
            break
    if absent is None:
        last, last_conf = present, "SEARCH_SCOPE_END_PRESENT"
    else:
        low, high = _month_index(present), _month_index(absent)
        while high - low > 1:
            middle = (low + high) // 2
            if exists(_month(middle)):
                low = middle
            else:
                high = middle
        last, last_conf = _month(low), "EXACT_MONTHLY_BOUNDARY"

    return {
        **common, "first_available_month": first.strftime("%Y-%m"),
        "last_available_month": last.strftime("%Y-%m"),
        "first_confidence": first_conf, "last_confidence": last_conf,
        "probes": evidence[start_evidence:],
    }


def _fetch_verified(
    spec: fetch.ObjectSpec, client: fetch.ArchiveHTTPClient,
    cache: dict[str, dict[str, Any]], probes: list[dict[str, Any]],
    limits: BackfillLimits, wall_clock: Callable[[], datetime],
) -> tuple[dict[str, Any], core.ParsedCSV | None]:
    sidecar = _probe(spec, client, cache, probes, wall_clock)
    common = {
        "symbol": spec.symbol, "dataset": spec.dataset, "period": spec.period,
        "period_start": spec.when.isoformat(), "interval": spec.interval,
        "role": spec.role, "object_key": spec.key, "url": spec.url,
        "checksum_url": spec.checksum_url, "checksum_http_status": sidecar["http_status"],
    }
    if sidecar["http_status"] == 404:
        return ({
            **common, "status": "ABSENT_CONFIRMED",
            "reason": "CHECKSUM_SIDECAR_HTTP_404",
            "absence_date": spec.when.isoformat(), "absence_dataset": spec.dataset,
            "absence_source": "checksum", "source_zip_sha256": None,
        }, None)

    response = client.get(spec.url, max_bytes=limits.max_zip_bytes)
    if response.status == 404:
        raise BackfillIntegrityError(f"ZIP_MISSING_404_WITH_CHECKSUM: {spec.key}")
    if response.status == 429 or 500 <= response.status <= 599:
        raise fetch.RetryableStop(f"ZIP HTTP {response.status}")
    if response.status in (403, 451):
        raise fetch.HostStop(f"archive host refused ZIP HTTP {response.status}")
    if response.status != 200:
        raise fetch.TransportFailure(f"ZIP HTTP {response.status}")
    if len(response.body) > limits.max_zip_bytes:
        raise fetch.PayloadTooLarge("ZIP exceeds configured cap")
    expected = str(sidecar["checksum_expected_sha256"])
    observed = _sha(response.body)
    if not core.verify_sha256(response.body, expected):
        raise BackfillIntegrityError(
            f"CHECKSUM_MISMATCH expected={expected} observed={observed}"
        )
    member, csv_payload = _zip_csv(response.body, limits.max_csv_bytes)
    try:
        if spec.dataset == "metrics":
            parsed, diagnostics = _metrics_payload(csv_payload, spec.symbol)
        elif spec.dataset == "fundingRate":
            parsed, diagnostics = _funding_payload(csv_payload, spec.symbol)
        else:
            parsed = core.parse_csv(csv_payload, spec.dataset, spec.symbol)
            diagnostics = {}
    except (core.ArchiveError, ValueError, UnicodeDecodeError) as exc:
        raise BackfillIntegrityError(f"SCHEMA_MISMATCH {spec.key}: {exc}") from exc

    record = {
        **common, "status": "PRESENT_VERIFIED",
        "zip_http_status": response.status,
        "checksum_expected_sha256": expected,
        "source_zip_sha256": observed, "checksum_verified": True,
        "zip_bytes": len(response.body),
        "downloaded_at_utc": core.format_metadata_timestamp(wall_clock()),
        "csv_member": member, "csv_bytes": len(csv_payload),
        "parser_version": "usdm_archive_core/1",
        **diagnostics,
    }
    return record, parsed


def _relative(dataset: str, interval: str, symbol: str) -> str:
    if dataset == "fundingRate":
        return f"{ROOT}/funding_rate/{interval}/{symbol}.csv"
    if dataset == "metrics":
        return f"{ROOT}/metrics/{interval}/{symbol}.csv"
    return f"{ROOT}/{PRICE_OUTPUT_DIRS[dataset]}/{interval}/{symbol}.csv"


def _plan_item(spec: fetch.ObjectSpec) -> list[Any]:
    """Compact checkpoint representation; symbol is stored once at the root."""
    return [spec.dataset, spec.period, spec.when.isoformat(), spec.interval, spec.role]


def _compact_boundary(value: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not value:
        return None
    return {
        key: value.get(key)
        for key in (
            "granularity", "source", "scope_start_month", "scope_end_month",
            "first_available_month", "last_available_month",
            "first_confidence", "last_confidence",
        )
    } | {"probe_count": len(value.get("probes") or [])}


def _compact_object_record(
    spec: fetch.ObjectSpec, record: Mapping[str, Any],
) -> dict[str, Any]:
    """Persist only key, status, row count, hashes and gap evidence.

    Symbol, dataset, period, interval and role are already encoded by object_key
    and the compact plan, so repeating them per object only inflates long runs.
    """
    compact: dict[str, Any] = {
        "key": spec.key,
        "status": record.get("status"),
    }
    row_count = record.get(
        "row_count",
        record.get("row_count_after_dedup", record.get("column_profile_row_count")),
    )
    if row_count is not None:
        compact["rows"] = int(row_count)
    for field in (
        "checksum_expected_sha256", "source_zip_sha256", "checksum_verified",
        "zip_bytes", "source_timestamp_unit", "duplicate_exact_count",
        "downloaded_at_utc",
    ):
        if record.get(field) is not None:
            compact[field] = record[field]
    if record.get("status") == "ABSENT_CONFIRMED":
        compact["gap"] = {
            "date": spec.when.isoformat(),
            "source": "checksum",
            "reason": record.get("reason", "CHECKSUM_SIDECAR_HTTP_404"),
        }
    if isinstance(record.get("gap_fill"), Mapping):
        compact["gap_fill"] = dict(record["gap_fill"])
    return compact


def _arbitration_inputs_path(symbol: str) -> str:
    return ARBITRATION_INPUTS_PATH.format(symbol=symbol)


def _arbitration_report_path(symbol: str) -> str:
    return ARBITRATION_REPORT_PATH.format(symbol=symbol)


def _metrics_profile_report_path(symbol: str) -> str:
    return METRICS_PROFILE_REPORT_PATH.format(symbol=symbol)


def _save_arbitration_rows(
    store: fetch.OutputStore, spec: fetch.ObjectSpec, rows: Sequence[Mapping[str, Any]],
) -> None:
    relative = _arbitration_inputs_path(spec.symbol)
    path = store.safe_path(relative)
    payload = store.read_json(relative) if path.exists() else {
        "schema_version": 1, "symbol": spec.symbol, "sources": {},
    }
    payload.setdefault("sources", {})[spec.key] = list(rows)
    store.write_json(relative, payload)


def _upsert_metrics_column_profile(
    store: fetch.OutputStore, symbol: str, day: date,
    column_status: Mapping[str, str],
) -> dict[str, Any]:
    """Persist per-day column states as adjacent equal-state date ranges."""
    relative = _metrics_profile_report_path(symbol)
    path = store.safe_path(relative)
    previous = store.read_json(relative) if path.exists() else {
        "schema_version": 1, "pipeline_version": PIPELINE_VERSION,
        "symbol": symbol, "columns": list(core.METRICS_COLUMNS[2:]), "runs": [],
    }
    daily: dict[str, dict[str, str]] = {}
    for run in previous.get("runs", []):
        start = date.fromisoformat(run["start_date"])
        end = date.fromisoformat(run["end_date"])
        cursor = start
        while cursor <= end:
            daily[cursor.isoformat()] = dict(run["columns"])
            cursor += timedelta(days=1)
    states = {column: str(column_status[column]) for column in core.METRICS_COLUMNS[2:]}
    daily[day.isoformat()] = states
    runs: list[dict[str, Any]] = []
    for label, states_for_day in sorted(daily.items()):
        current_day = date.fromisoformat(label)
        if (
            runs and runs[-1]["columns"] == states_for_day
            and date.fromisoformat(runs[-1]["end_date"]) + timedelta(days=1) == current_day
        ):
            runs[-1]["end_date"] = label
            runs[-1]["days"] += 1
        else:
            runs.append({
                "start_date": label, "end_date": label,
                "days": 1, "columns": states_for_day,
            })
    report = {
        "schema_version": 1, "pipeline_version": PIPELINE_VERSION,
        "symbol": symbol, "columns": list(core.METRICS_COLUMNS[2:]),
        "day_count": len(daily), "run_count": len(runs), "runs": runs,
    }
    store.write_json(relative, report)
    raw = store.safe_path(relative).read_bytes()
    return {"path": relative, "sha256": _sha(raw), "bytes": len(raw),
            "day_count": len(daily), "run_count": len(runs)}


def _arbitration_summary(
    detail: Mapping[str, Any], report_bytes: bytes, report_path: str,
) -> dict[str, Any]:
    validations = list(detail.get("validation") or [])
    validation_status_counts: dict[str, int] = defaultdict(int)
    bucket_status_counts: dict[str, int] = defaultdict(int)
    bucket_count = flagged_bucket_count = large_count = 0
    for report in validations:
        validation_status_counts[str(report.get("status", "UNKNOWN"))] += 1
        buckets = report.get("bucket_results") or []
        bucket_count += len(buckets)
        for bucket in buckets:
            status = str(bucket.get("bucket_status", "UNKNOWN"))
            bucket_status_counts[status] += 1
            if bucket.get("reference_deviation_flags"):
                flagged_bucket_count += 1
            if "REFERENCE_DEVIATION_LARGE" in (bucket.get("reference_deviation_flags") or []):
                large_count += 1
    return {
        "status": detail.get("status", "NOT_RUN"),
        "sample_month": detail.get("sample_month"),
        "selection_policy": detail.get("selection_policy"),
        "sample_month_count_per_symbol": 1,
        "validation_count": len(validations),
        "validation_status_counts": dict(sorted(validation_status_counts.items())),
        "bucket_count": bucket_count,
        "bucket_status_counts": dict(sorted(bucket_status_counts.items())),
        "flagged_bucket_count": flagged_bucket_count,
        "reference_deviation_large_bucket_count": large_count,
        "details_path": report_path,
        "details_bytes": len(report_bytes),
        "details_sha256": _sha(report_bytes),
    }


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    if not path.exists():
        return [], []
    with path.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames is None:
            raise BackfillIntegrityError(f"CSV header missing: {path}")
        return list(reader.fieldnames), [dict(row) for row in reader]


def _upsert_csv(
    store: fetch.OutputStore, relative: str, fields: Sequence[str],
    rows: Iterable[Mapping[str, Any]], key_fields: Sequence[str],
    *, replace_existing_keys: bool = False,
) -> dict[str, Any]:
    path = store.safe_path(relative)
    old_fields, old_rows = _read_csv(path)
    if old_fields and tuple(old_fields) != tuple(fields):
        raise BackfillIntegrityError(f"output schema mismatch: {relative}")
    merged: dict[tuple[str, ...], dict[str, str]] = {}
    for row in old_rows:
        clean = {field: _csv_value(row.get(field)) for field in fields}
        key = tuple(clean[field] for field in key_fields)
        if key in merged and merged[key] != clean:
            raise BackfillIntegrityError(f"duplicate existing output key: {relative} {key}")
        merged[key] = clean
    for item in rows:
        clean = {field: _csv_value(item.get(field)) for field in fields}
        key = tuple(clean[field] for field in key_fields)
        if key in merged and merged[key] != clean and not replace_existing_keys:
            raise BackfillIntegrityError(f"duplicate output key conflict: {relative} {key}")
        merged[key] = clean
    ordered = [merged[key] for key in sorted(merged, key=lambda tup: tuple(
        (0, int(x)) if x.isdigit() else (1, x) for x in tup
    ))]
    payload = _csv_bytes([fields] + [[row[field] for field in fields] for row in ordered])
    store.write_bytes(relative, payload)
    return {"path": relative, "row_count": len(ordered), "bytes": len(payload), "sha256": _sha(payload)}


def _process(
    spec: fetch.ObjectSpec, parsed: core.ParsedCSV, record: dict[str, Any],
    store: fetch.OutputStore, checkpoint: dict[str, Any],
) -> None:
    if spec.dataset in PRICE_FAMILIES:
        rows = []
        seen: dict[int, dict[str, Any]] = {}
        for raw in parsed.rows:
            stamp = core.normalize_timestamp(raw["open_time"], "ms")
            row: dict[str, Any] = {"open_time": stamp}
            for field in ("open", "high", "low", "close"):
                row[field] = _csv_value(Decimal(str(raw[field])))
            fields = KLINE_FIELDS if spec.dataset == "klines" else PRICE_FIELDS
            if spec.dataset == "klines":
                row.update({
                    "volume": _csv_value(Decimal(str(raw["volume"]))),
                    "close_time": core.normalize_timestamp(raw["close_time"], "ms"),
                    "quote_asset_volume": _csv_value(Decimal(str(raw["quote_asset_volume"]))),
                    "number_of_trades": str(int(raw["number_of_trades"])),
                    "taker_buy_base_asset_volume": _csv_value(Decimal(str(raw["taker_buy_base_asset_volume"]))),
                    "taker_buy_quote_asset_volume": _csv_value(Decimal(str(raw["taker_buy_quote_asset_volume"]))),
                    "ignore": _csv_value(Decimal(str(raw["ignore"]))),
                })
            if stamp in seen and seen[stamp] != row:
                raise BackfillIntegrityError(f"conflicting price duplicate: {stamp}")
            seen[stamp] = row
        rows = [seen[key] for key in sorted(seen)]
        if spec.role.startswith("direct_validation_"):
            _save_arbitration_rows(store, spec, rows)
            record["row_count"] = len(rows)
        else:
            output = _upsert_csv(store, _relative(spec.dataset, "1h", spec.symbol),
                                 fields, rows, ("open_time",))
            record.update({
                "row_count": len(rows), "first_timestamp_ms": rows[0]["open_time"] if rows else None,
                "last_timestamp_ms": rows[-1]["open_time"] if rows else None, "output_1h": output,
            })
        return

    if spec.dataset == "metrics":
        for interval, millis in (("1h", 3_600_000), ("4h", 14_400_000), ("1d", 86_400_000)):
            aggregate, _ = core.aggregate_metrics_5m(parsed.rows, millis)
            rows = [{key: _csv_value(value) for key, value in row.items()} for row in aggregate]
            output = _upsert_csv(store, _relative("metrics", interval, spec.symbol),
                                 METRICS_FIELDS, rows, ("symbol", "open_time"))
            record.setdefault("metrics_outputs", {})[interval] = output
        timestamps = [core.normalize_timestamp(row["create_time"]) for row in parsed.rows]
        profile_summary = _upsert_metrics_column_profile(
            store, spec.symbol, spec.when, record.get("column_status", {})
        )
        record.update({
            "row_count": len(parsed.rows),
            "first_timestamp_ms": min(timestamps),
            "last_timestamp_ms": max(timestamps),
            "metrics_profile_report": profile_summary,
        })
        return

    if spec.dataset == "fundingRate":
        rows = [{
            "calc_time": core.normalize_timestamp(row["calc_time"], "ms"),
            "funding_interval_hours": _csv_value(Decimal(str(row["funding_interval_hours"]))),
            "last_funding_rate": _csv_value(Decimal(str(row["last_funding_rate"]))),
        } for row in parsed.rows]
        output = _upsert_csv(store, f"{ROOT}/funding_rate/events/{spec.symbol}.csv",
                             FUNDING_EVENT_FIELDS, rows, ("calc_time",))
        record.update({"row_count": len(rows), "funding_output": output})
        return
    raise BackfillPlanError(f"unsupported dataset: {spec.dataset}")




def _normalized_price_rows(
    dataset: str, parsed: core.ParsedCSV, *, day: date | None = None,
) -> tuple[tuple[str, ...], dict[int, dict[str, str]], list[dict[str, Any]]]:
    """Normalize price rows to the output schema and collect daily validation anomalies."""
    if dataset not in PRICE_FAMILIES or parsed.dataset != dataset:
        raise BackfillIntegrityError(f"price dataset mismatch: {dataset}/{parsed.dataset}")
    if len(parsed.columns) != len(core.KLINE_COLUMNS) or set(parsed.columns) != set(core.KLINE_COLUMNS):
        raise BackfillIntegrityError(f"price source columns mismatch: {dataset}")
    fields = KLINE_FIELDS if dataset == "klines" else PRICE_FIELDS
    day_start_ms = (
        int(datetime.combine(day, time.min, tzinfo=timezone.utc).timestamp() * 1000)
        if day is not None else None
    )
    day_end_ms = day_start_ms + 86_400_000 if day_start_ms is not None else None
    rows: dict[int, dict[str, str]] = {}
    conflicted_timestamps: set[int] = set()
    anomalies: list[dict[str, Any]] = []
    for row_index, raw in enumerate(parsed.rows):
        stamp = core.normalize_timestamp(raw["open_time"], "ms")
        if day_start_ms is not None and (
            stamp % 3_600_000 != 0 or not day_start_ms <= stamp < day_end_ms
        ):
            anomalies.append({
                "code": "DAILY_TIMESTAMP_OUTSIDE_ALIGNED_UTC_DAY",
                "row_index": row_index,
                "open_time_ms": stamp,
            })
            continue
        row: dict[str, str] = {
            "open_time": str(stamp),
            "open": _csv_value(Decimal(str(raw["open"]))),
            "high": _csv_value(Decimal(str(raw["high"]))),
            "low": _csv_value(Decimal(str(raw["low"]))),
            "close": _csv_value(Decimal(str(raw["close"]))),
        }
        close_time = core.normalize_timestamp(raw["close_time"], "ms")
        if close_time != stamp + 3_599_999:
            anomalies.append({
                "code": "DAILY_CLOSE_TIME_NOT_ALIGNED_TO_HOUR",
                "open_time_ms": stamp,
                "close_time_ms": close_time,
                "expected_close_time_ms": stamp + 3_599_999,
            })
            continue
        if dataset == "klines":
            row.update({
                "volume": _csv_value(Decimal(str(raw["volume"]))),
                "close_time": str(close_time),
                "quote_asset_volume": _csv_value(Decimal(str(raw["quote_asset_volume"]))),
                "number_of_trades": str(int(raw["number_of_trades"])),
                "taker_buy_base_asset_volume": _csv_value(Decimal(str(raw["taker_buy_base_asset_volume"]))),
                "taker_buy_quote_asset_volume": _csv_value(Decimal(str(raw["taker_buy_quote_asset_volume"]))),
                "ignore": _csv_value(Decimal(str(raw["ignore"]))),
            })
        if stamp in conflicted_timestamps:
            continue
        previous = rows.get(stamp)
        if previous is not None and previous != row:
            anomalies.append({
                "code": "DAILY_DUPLICATE_TIMESTAMP_CONFLICT",
                "open_time_ms": stamp,
            })
            rows.pop(stamp, None)
            conflicted_timestamps.add(stamp)
            continue
        if previous is None:
            rows[stamp] = row
    return tuple(fields), rows, anomalies


def _price_continuity_gap_pct(previous: Mapping[str, Any], following: Mapping[str, Any]) -> Decimal | None:
    previous_close = Decimal(str(previous["close"]))
    following_open = Decimal(str(following["open"]))
    if previous_close == 0:
        return None
    return abs(following_open - previous_close) * Decimal(100) / abs(previous_close)


def _price_continuity_gap_abs(previous: Mapping[str, Any], following: Mapping[str, Any]) -> Decimal:
    return abs(Decimal(str(following["open"])) - Decimal(str(previous["close"])))


def _gap_fill_entry(checkpoint: dict[str, Any], dataset: str, day: date) -> dict[str, Any] | None:
    return next((
        item for item in checkpoint.setdefault("gap_fills", [])
        if item.get("dataset") == dataset and item.get("date") == day.isoformat()
    ), None)


def _refresh_dynamic_plan(
    store: fetch.OutputStore, checkpoint: dict[str, Any],
    plan: Sequence[fetch.ObjectSpec], objects: list[Any],
    pending: Sequence[Mapping[str, Any]], symbol: str, first: date, last: date,
    sample: date | None, updated_at: datetime,
) -> None:
    checkpoint["plan"] = [_plan_item(spec) for spec in plan]
    checkpoint["objects"] = objects
    checkpoint["pending_publication"] = list(pending)
    payload = {
        "symbol": symbol, "from": first.strftime("%Y-%m"), "to": last.strftime("%Y-%m"),
        "plan": checkpoint["plan"], "pending_publication": list(pending),
        "sample_month": sample.isoformat() if sample else None,
    }
    checkpoint["plan_sha256"] = _sha(json.dumps(
        payload, sort_keys=True, separators=(",", ":")
    ).encode("utf-8"))
    checkpoint["updated_at_utc"] = core.format_metadata_timestamp(updated_at)
    store.write_json(CHECKPOINT_PATH, checkpoint)


def _schedule_daily_gap_fills(
    monthly_spec: fetch.ObjectSpec, store: fetch.OutputStore,
    plan: list[fetch.ObjectSpec], objects: list[Any],
    checkpoint: dict[str, Any], pending: list[dict[str, Any]],
    now: datetime, symbol: str, first: date, last: date, sample: date | None,
    metadata_now: datetime,
) -> bool:
    """Append publishable daily 1h objects for missing UTC candles in one monthly ZIP."""
    if (
        monthly_spec.period != "monthly" or monthly_spec.interval != "1h"
        or monthly_spec.role != "primary_1h" or monthly_spec.dataset not in PRICE_FAMILIES
    ):
        return False
    _, source_rows = _read_csv(store.safe_path(_relative(monthly_spec.dataset, "1h", symbol)))
    month_start = monthly_spec.when
    month_end = add_months(month_start, 1)
    observed: dict[date, set[int]] = defaultdict(set)
    for row in source_rows:
        stamp = int(row["open_time"])
        when = datetime.fromtimestamp(stamp / 1000, tz=timezone.utc)
        if month_start <= when.date() < month_end:
            observed[when.date()].add(stamp)

    changed = False
    existing_keys = {spec.key for spec in plan}
    for day_number in range(1, _month_days(month_start) + 1):
        day = date(month_start.year, month_start.month, day_number)
        day_start_ms = int(datetime.combine(day, time.min, tzinfo=timezone.utc).timestamp() * 1000)
        expected = list(range(day_start_ms, day_start_ms + 86_400_000, 3_600_000))
        missing = [stamp for stamp in expected if stamp not in observed.get(day, set())]
        if not missing:
            continue

        entry = _gap_fill_entry(checkpoint, monthly_spec.dataset, day)
        if entry is None:
            entry = {
                "family": PRICE_OUTPUT_DIRS[monthly_spec.dataset],
                "dataset": monthly_spec.dataset,
                "date": day.isoformat(),
                "monthly_object_key": monthly_spec.key,
                "status": "PENDING_DAILY",
                "missing_open_times_ms": missing,
                "candles_added": 0,
                "conflicts": [],
                "anomalies": [],
            }
            checkpoint.setdefault("gap_fills", []).append(entry)
        else:
            entry["missing_open_times_ms"] = sorted(set(
                entry.get("missing_open_times_ms", []) + missing
            ))
            if entry.get("monthly_object_key") is None:
                entry["monthly_object_key"] = monthly_spec.key

        daily_spec = fetch.ObjectSpec(
            symbol, monthly_spec.dataset, "daily", day, "1h", "daily_gap_fill"
        )
        entry["object_key"] = daily_spec.key
        if daily_spec.key in existing_keys:
            continue
        if not _daily_ready(day, now):
            entry["status"] = "PENDING_PUBLICATION"
            pending_record = {
                "symbol": symbol, "dataset": monthly_spec.dataset,
                "period_start": day.isoformat(), "period": "daily",
                "status": "PENDING_PUBLICATION",
                "reason": "DAILY_GAP_FILL_NOT_YET_PUBLISHABLE",
            }
            if pending_record not in pending:
                pending.append(pending_record)
                changed = True
            continue
        if entry.get("status") in {
            "FILLED_FROM_DAILY", "PARTIALLY_FILLED_FROM_DAILY",
            "DAILY_CHECKSUM_404", "DAILY_VALIDATION_INCOMPLETE",
        }:
            continue
        entry["status"] = "PENDING_DAILY"
        pending[:] = [
            item for item in pending
            if not (
                item.get("dataset") == monthly_spec.dataset
                and item.get("period_start") == day.isoformat()
                and item.get("reason") == "DAILY_GAP_FILL_NOT_YET_PUBLISHABLE"
            )
        ]
        plan.append(daily_spec)
        objects.append(None)
        existing_keys.add(daily_spec.key)
        changed = True

    if changed:
        _refresh_dynamic_plan(
            store, checkpoint, plan, objects, pending,
            symbol, first, last, sample, metadata_now,
        )
    return changed


def _apply_daily_gap_fill(
    spec: fetch.ObjectSpec, parsed: core.ParsedCSV, record: dict[str, Any],
    store: fetch.OutputStore, checkpoint: dict[str, Any],
    tolerance_pct: float, premium_abs_tolerance: float,
) -> dict[str, Any]:
    """Insert only missing daily candles; monthly values always win on overlap."""
    entry = _gap_fill_entry(checkpoint, spec.dataset, spec.when)
    if entry is None:
        raise BackfillPlanError(f"daily gap-fill catalog entry missing: {spec.key}")
    relative = _relative(spec.dataset, "1h", spec.symbol)
    fields, monthly_rows_raw = _read_csv(store.safe_path(relative))
    expected_fields = KLINE_FIELDS if spec.dataset == "klines" else PRICE_FIELDS
    if tuple(fields) != tuple(expected_fields):
        raise BackfillIntegrityError(f"monthly output schema missing/mismatched for daily fill: {relative}")
    monthly_rows = {int(row["open_time"]): row for row in monthly_rows_raw}

    daily_fields, daily_rows, anomalies = _normalized_price_rows(
        spec.dataset, parsed, day=spec.when
    )
    if tuple(daily_fields) != tuple(fields):
        raise BackfillIntegrityError(f"daily/monthly output columns differ: {spec.key}")

    day_start_ms = int(datetime.combine(spec.when, time.min, tzinfo=timezone.utc).timestamp() * 1000)
    expected_day = set(range(day_start_ms, day_start_ms + 86_400_000, 3_600_000))
    missing_targets = set(int(x) for x in entry.get("missing_open_times_ms", []))
    missing_daily = sorted(expected_day - set(daily_rows))
    extra_daily = sorted(set(daily_rows) - expected_day)
    missing_required = sorted(missing_targets - set(daily_rows))
    if missing_required:
        anomalies.append({
            "code": "DAILY_SOURCE_MISSING_REQUIRED_HOURS",
            "missing_open_times_ms": missing_required,
        })
    if extra_daily:
        anomalies.append({
            "code": "DAILY_SOURCE_EXTRA_HOURS",
            "open_times_ms": extra_daily,
        })

    is_premium = spec.dataset == "premiumIndexKlines"
    tolerance = Decimal(str(premium_abs_tolerance if is_premium else tolerance_pct))
    unsafe: set[int] = set()

    def continuity_gap(previous: Mapping[str, Any], following: Mapping[str, Any]) -> Decimal | None:
        if is_premium:
            return _price_continuity_gap_abs(previous, following)
        return _price_continuity_gap_pct(previous, following)

    def add_continuity_anomaly(
        previous: Mapping[str, Any], following: Mapping[str, Any], *,
        previous_time: int | None = None, following_time: int | None = None,
        open_time: int | None = None, neighbor: str | None = None, source: str,
    ) -> None:
        gap = continuity_gap(previous, following)
        if gap is not None and gap <= tolerance:
            return
        if following_time is not None:
            unsafe.add(following_time)
        if open_time is not None:
            unsafe.add(open_time)
        anomaly = {
            "code": "OPEN_CLOSE_CONTINUITY_ABOVE_TOLERANCE",
            "previous_open_time_ms": previous_time,
            "following_open_time_ms": following_time,
            "open_time_ms": open_time,
            "neighbor": neighbor,
            "source": source,
            "continuity_metric": "absolute" if is_premium else "relative_percent",
        }
        if is_premium:
            anomaly.update({"gap_abs": str(gap), "tolerance_abs": str(tolerance)})
        else:
            anomaly.update({
                "gap_pct": str(gap) if gap is not None else None,
                "tolerance_pct": str(tolerance),
            })
        anomalies.append({key: value for key, value in anomaly.items() if value is not None})

    sorted_daily = sorted(daily_rows)
    for previous_time, following_time in zip(sorted_daily, sorted_daily[1:]):
        if following_time - previous_time != 3_600_000:
            continue
        add_continuity_anomaly(
            daily_rows[previous_time], daily_rows[following_time],
            previous_time=previous_time, following_time=following_time,
            source="daily_internal",
        )

    missing_targets = set(int(x) for x in entry.get("missing_open_times_ms", []))
    added: list[dict[str, str]] = []
    conflicts: list[dict[str, Any]] = []
    identical_existing = 0
    combined_rows: dict[int, Mapping[str, Any]] = dict(monthly_rows)
    for stamp, daily_row in daily_rows.items():
        monthly_row = monthly_rows.get(stamp)
        if monthly_row is not None:
            if monthly_row == daily_row:
                identical_existing += 1
            else:
                conflicts.append({
                    "code": "MONTHLY_DAILY_CONFLICT",
                    "open_time_ms": stamp,
                    "differing_fields": [
                        field for field in fields if monthly_row.get(field) != daily_row.get(field)
                    ],
                    "monthly_row": dict(monthly_row),
                    "daily_row": dict(daily_row),
                    "resolution": "KEEP_MONTHLY",
                })
            continue
        combined_rows[stamp] = daily_row

    for stamp in sorted(missing_targets):
        daily_row = daily_rows.get(stamp)
        if daily_row is None or stamp in monthly_rows:
            continue
        left = combined_rows.get(stamp - 3_600_000)
        right = combined_rows.get(stamp + 3_600_000)
        for neighbor, side in ((left, "left"), (right, "right")):
            if neighbor is None:
                continue
            previous, following = (
                (neighbor, daily_row) if side == "left" else (daily_row, neighbor)
            )
            add_continuity_anomaly(
                previous, following, open_time=stamp, neighbor=side,
                source="monthly_daily_boundary",
            )

    # A daily archive is atomic: any validation anomaly rejects the whole
    # candidate day. Monthly rows remain untouched; only a fully validated
    # daily object may contribute missing candles.
    if not anomalies:
        added = [
            daily_rows[stamp] for stamp in sorted(missing_targets)
            if stamp in daily_rows and stamp not in monthly_rows
        ]

    if added:
        _upsert_csv(store, relative, fields, added, ("open_time",))
    added_stamps = sorted(int(row["open_time"]) for row in added)
    remaining = sorted(missing_targets - set(added_stamps))
    if added_stamps and not remaining:
        status = "FILLED_FROM_DAILY"
    elif added_stamps:
        status = "PARTIALLY_FILLED_FROM_DAILY"
    else:
        status = "DAILY_VALIDATION_INCOMPLETE"
    summary = {
        "family": PRICE_OUTPUT_DIRS[spec.dataset],
        "dataset": spec.dataset,
        "date": spec.when.isoformat(),
        "object_key": spec.key,
        "source_zip_sha256": record.get("source_zip_sha256"),
        "candles_added": len(added_stamps),
        "added_open_times_ms": added_stamps,
        "requested_missing_open_times_ms": sorted(missing_targets),
        "remaining_missing_open_times_ms": remaining,
        "identical_monthly_rows": identical_existing,
        "conflicts": conflicts,
        "anomalies": anomalies,
        "continuity_tolerance_pct": str(tolerance_pct),
        "continuity_tolerance_premium_abs": str(premium_abs_tolerance),
        "continuity_mode": "absolute" if is_premium else "relative_percent",
        "status": status,
    }
    entry.update(summary)
    record["gap_fill"] = summary
    return summary


def _mark_daily_gap_fill_absent(
    spec: fetch.ObjectSpec, record: dict[str, Any], checkpoint: dict[str, Any],
) -> dict[str, Any]:
    entry = _gap_fill_entry(checkpoint, spec.dataset, spec.when)
    if entry is None:
        raise BackfillPlanError(f"daily gap-fill catalog entry missing: {spec.key}")
    summary = {
        "family": PRICE_OUTPUT_DIRS[spec.dataset],
        "dataset": spec.dataset,
        "date": spec.when.isoformat(),
        "object_key": spec.key,
        "source_zip_sha256": None,
        "candles_added": 0,
        "added_open_times_ms": [],
        "requested_missing_open_times_ms": sorted(entry.get("missing_open_times_ms", [])),
        "remaining_missing_open_times_ms": sorted(entry.get("missing_open_times_ms", [])),
        "identical_monthly_rows": 0,
        "conflicts": [],
        "anomalies": [],
        "status": "DAILY_CHECKSUM_404",
    }
    entry.update(summary)
    record["gap_fill"] = summary
    return summary

def _price_rows(store: fetch.OutputStore, dataset: str, symbol: str) -> list[dict[str, str]]:
    fields, rows = _read_csv(store.safe_path(_relative(dataset, "1h", symbol)))
    expected = KLINE_FIELDS if dataset == "klines" else PRICE_FIELDS
    if rows and tuple(fields) != tuple(expected):
        raise BackfillIntegrityError(f"1h output schema mismatch: {dataset}")
    return rows


def _finalize_price(store: fetch.OutputStore, symbol: str) -> list[dict[str, Any]]:
    gaps: list[dict[str, Any]] = []
    for dataset in PRICE_FAMILIES:
        source = _price_rows(store, dataset, symbol)
        if not source:
            continue
        timestamps = sorted(int(row["open_time"]) for row in source)
        for left, right in zip(timestamps, timestamps[1:]):
            missing = (right - left) // 3_600_000 - 1
            if missing > 0:
                gaps.append({
                    "symbol": symbol, "dataset": dataset, "interval": "1h",
                    "start_missing_ms": left + 3_600_000, "end_missing_ms": right - 3_600_000,
                    "missing_candles": missing, "reason": "MISSING_1H_SOURCE_CANDLES",
                    "classified": True,
                })
        for interval, millis in (("4h", 14_400_000), ("1d", 86_400_000)):
            aggregate, discarded = core.aggregate_ohlcv_1h(source, millis, dataset)
            fields = KLINE_DERIVED_FIELDS if dataset == "klines" else PRICE_FIELDS
            rows = [{field: _csv_value(item.get(field)) for field in fields} for item in aggregate]
            if rows:
                _upsert_csv(store, _relative(dataset, interval, symbol), fields, rows, ("open_time",))
            for item in discarded:
                gaps.append({
                    "symbol": symbol, "dataset": dataset, "interval": interval,
                    "bucket_open_time_ms": item["open_time"],
                    "missing_open_times_ms": list(item["missing_open_times"]),
                    "reason": "MISSING_1H_SOURCE_CANDLES", "classified": True,
                })
    return gaps


def _finalize_funding(store: fetch.OutputStore, symbol: str) -> None:
    _, raw = _read_csv(store.safe_path(f"{ROOT}/funding_rate/events/{symbol}.csv"))
    events = [{
        "calc_time": int(row["calc_time"]),
        "funding_interval_hours": Decimal(row["funding_interval_hours"]),
        "last_funding_rate": Decimal(row["last_funding_rate"]),
    } for row in raw]
    for interval, millis in (("1h", 3_600_000), ("4h", 14_400_000), ("1d", 86_400_000)):
        _, candles = _read_csv(store.safe_path(_relative("klines", interval, symbol)))
        if not candles:
            continue
        grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for event in events:
            grouped[(event["calc_time"] // millis) * millis].append(event)
        rows = []
        for candle in candles:
            bucket = int(candle["open_time"])
            hits = sorted(grouped.get(bucket, []), key=lambda row: row["calc_time"])
            rates = [row["last_funding_rate"] for row in hits]
            rows.append({
                "open_time": bucket, "funding_event_count": len(hits),
                "funding_interval_hours_last": hits[-1]["funding_interval_hours"] if hits else None,
                "funding_rate_last": rates[-1] if rates else None,
                "funding_rate_mean": sum(rates, Decimal(0)) / Decimal(len(rates)) if rates else None,
                "funding_rate_sum_simple": sum(rates, Decimal(0)) if rates else None,
                "last_funding_event_time": hits[-1]["calc_time"] if hits else None,
                "next_event_unknown": True,
            })
        _upsert_csv(store, _relative("fundingRate", interval, symbol),
                    FUNDING_AGG_FIELDS, rows, ("open_time",), replace_existing_keys=True)


def _arbitrate_sample(
    store: fetch.OutputStore, symbol: str, sample: date | None,
    plan: Sequence[fetch.ObjectSpec], records: Sequence[Mapping[str, Any] | None],
) -> dict[str, Any]:
    report_path = _arbitration_report_path(symbol)
    if sample is None:
        detail = {
            "schema_version": 1, "pipeline_version": PIPELINE_VERSION,
            "symbol": symbol, "status": "NOT_RUN",
            "reason": "NO_CLOSED_MONTH_IN_RANGE", "sample_month": None,
            "validation": [],
        }
        store.write_json(report_path, detail)
        return _arbitration_summary(detail, store.safe_path(report_path).read_bytes(), report_path)
    direct = {
        (spec.dataset, spec.interval): record
        for spec, record in zip(plan, records)
        if spec.when == sample and spec.role.startswith("direct_validation_")
    }
    inputs_path = store.safe_path(_arbitration_inputs_path(symbol))
    cached_sources = (
        store.read_json(_arbitration_inputs_path(symbol)).get("sources", {})
        if inputs_path.exists() else {}
    )
    specs: list[fetch.ObjectSpec] = []
    parsed: dict[str, core.ParsedCSV] = {}
    start_ms = int(datetime.combine(sample, time.min, tzinfo=timezone.utc).timestamp() * 1000)
    end_ms = int(datetime.combine(add_months(sample, 1), time.min, tzinfo=timezone.utc).timestamp() * 1000)
    for dataset in PRICE_FAMILIES:
        rows = [row for row in _price_rows(store, dataset, symbol)
                if start_ms <= int(row["open_time"]) < end_ms]
        source_spec = fetch.ObjectSpec(symbol, dataset, "monthly", sample, "1h", "primary_1h")
        specs.append(source_spec)
        if rows:
            parsed[source_spec.key] = core.ParsedCSV(
                dataset, tuple(KLINE_FIELDS if dataset == "klines" else PRICE_FIELDS),
                tuple(rows), False, symbol,
            )
        for interval in ("4h", "1d"):
            direct_spec = fetch.ObjectSpec(
                symbol, dataset, "monthly", sample, interval, f"direct_validation_{interval}"
            )
            specs.append(direct_spec)
            record = direct.get((dataset, interval))
            if isinstance(record, Mapping) and record.get("status") == "PRESENT_VERIFIED":
                validation_rows = cached_sources.get(direct_spec.key) or []
                if validation_rows:
                    parsed[direct_spec.key] = core.ParsedCSV(
                        dataset, tuple(validation_rows[0].keys()), tuple(validation_rows), False, symbol
                    )
    reports = fetch._build_aggregation_report(
        specs, parsed, reference_tolerance_pct=REFERENCE_TOLERANCE_PCT,
        archive_anomaly_threshold_pct=ARCHIVE_ANOMALY_THRESHOLD_PCT,
        reference_large_deviation_threshold_pct=REFERENCE_LARGE_DEVIATION_THRESHOLD_PCT,
    )
    statuses = [item.get("status") for item in reports]
    state = (
        "MISMATCH_UNRESOLVED" if "MISMATCH_UNRESOLVED" in statuses
        else "COMPLETE" if reports and all(s in {"PASS", "PASS_WITH_FLAGS"} for s in statuses)
        else "PARTIAL"
    )
    large = [
        {"dataset": report.get("dataset"), "interval": report.get("interval"), **item}
        for report in reports for item in report.get("reference_deviation_large_buckets", [])
    ]
    detail = {
        "schema_version": 1, "pipeline_version": PIPELINE_VERSION,
        "symbol": symbol, "status": state,
        "sample_month": sample.strftime("%Y-%m"),
        "selection_policy": "middle publishable closed month in requested range; one sample month per symbol",
        "validation": reports,
        "reference_deviation_large_buckets": large,
    }
    store.write_json(report_path, detail)
    return _arbitration_summary(detail, store.safe_path(report_path).read_bytes(), report_path)


def _outputs_manifest(store: fetch.OutputStore) -> list[dict[str, Any]]:
    folder = store.safe_path(ROOT)
    outputs = []
    if not folder.exists():
        return outputs
    for path in sorted(folder.rglob("*.csv")):
        if not path.is_file():
            continue
        raw = path.read_bytes()
        fields, rows = _read_csv(path)
        outputs.append({
            "path": path.relative_to(store.root).as_posix(),
            "row_count": len(rows), "columns": fields, "bytes": len(raw),
            "sha256": _sha(raw),
            "first_timestamp_ms": int(rows[0]["open_time"]) if rows and rows[0].get("open_time", "").isdigit() else None,
            "last_timestamp_ms": int(rows[-1]["open_time"]) if rows and rows[-1].get("open_time", "").isdigit() else None,
        })
    return outputs


def _family_coverage(
    plan: Sequence[fetch.ObjectSpec], records: Sequence[Mapping[str, Any] | None],
) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[tuple[date, Mapping[str, Any]]]] = defaultdict(list)
    for spec, record in zip(plan, records):
        if isinstance(record, Mapping) and record.get("status") == "PRESENT_VERIFIED":
            if not spec.role.startswith("direct_validation_"):
                grouped[spec.dataset].append((spec.when, record))
    result = {}
    for dataset in (*PRICE_FAMILIES, "metrics", "fundingRate"):
        items = grouped.get(dataset, [])
        result[dataset] = {
            "first_observed_period": min((d for d, _ in items), default=None),
            "last_observed_period": max((d for d, _ in items), default=None),
            "verified_objects": len(items), "discovery_method": "first/last verified object in requested range",
            "global_boundary_claim": False,
        }
        for field in ("first_observed_period", "last_observed_period"):
            if result[dataset][field] is not None:
                result[dataset][field] = result[dataset][field].isoformat()
        if not items:
            result[dataset]["discovery_status"] = "NOT_OBSERVED_IN_REQUESTED_RANGE"
        else:
            result[dataset]["discovery_status"] = "OBSERVED_WITHIN_REQUESTED_RANGE"
    return result


def _gate_series(
    outputs: Sequence[Mapping[str, Any]], records: Sequence[Mapping[str, Any] | None],
    gaps: Sequence[Mapping[str, Any]], plan: Sequence[fetch.ObjectSpec],
) -> list[dict[str, Any]]:
    hashes_by_dataset: dict[str, list[str]] = defaultdict(list)
    for spec, record in zip(plan, records):
        if isinstance(record, Mapping) and record.get("status") == "PRESENT_VERIFIED":
            digest = record.get("source_zip_sha256")
            if digest:
                hashes_by_dataset[spec.dataset].append(str(digest))
    series = []
    for output in outputs:
        path = str(output["path"])
        parts = path.split("/")
        if "funding_rate" in parts:
            dataset = "fundingRate"
            interval = parts[-2] if parts[-2] != "events" else "events"
        else:
            directory = parts[-3]
            dataset = next((key for key, value in PRICE_OUTPUT_DIRS.items() if value == directory), directory)
            interval = parts[-2]
        relevant = [g for g in gaps if g.get("dataset") == dataset]
        hashes = hashes_by_dataset.get(dataset, [])
        series.append({
            "symbol": path.rsplit("/", 1)[-1].removesuffix(".csv"),
            "dataset": dataset, "interval": interval,
            "status": "DEGRADED" if relevant else "PRESENT",
            "source_zip_sha256": hashes[0] if hashes else None,
            "checksum_verified": bool(hashes),
            "derived_sha256": output["sha256"], "derived_hash_verified": True,
            "last_closed_timestamp_ms": output.get("last_timestamp_ms"),
            "known_gap_count": len(relevant), "unclassified_gaps": [],
            "duplicate_conflicts": [],
        })
    return series


def _gate_markdown(gate: Mapping[str, Any], coverage: Mapping[str, Any]) -> bytes:
    lines = [
        "# USD-M Futures Data Gate", "",
        f"- Estado: **{gate.get('status')}**",
        f"- Evaluado: {gate.get('evaluated_at_utc')}",
        f"- Generado: {gate.get('generated_at_utc')}",
        f"- Series: {gate.get('series_count')}", "", "## Errores",
    ]
    lines.extend([f"- {x}" for x in gate.get("errors", [])] or ["- Ninguno"])
    lines.extend(["", "## Advertencias"])
    lines.extend([f"- {x}" for x in gate.get("warnings", [])] or ["- Ninguna"])
    lines.extend(["", "## Semántica de estados"])
    for state, description in gate.get("status_descriptions", {}).items():
        lines.append(f"- **{state}**: {description}")
    lines.extend(["", "## Fechas observadas"])
    for dataset, item in sorted(coverage.items()):
        lines.append(
            f"- {dataset}: {item.get('first_observed_period') or 'N/D'} a "
            f"{item.get('last_observed_period') or 'N/D'} ({item.get('verified_objects')} objetos)"
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


def _restore_plan(checkpoint: Mapping[str, Any]) -> tuple[fetch.ObjectSpec, ...]:
    raw = checkpoint.get("plan")
    if not isinstance(raw, list) or not raw:
        raise BackfillPlanError("checkpoint plan is missing")
    symbol = str(checkpoint.get("symbol"))
    restored = []
    for item in raw:
        if isinstance(item, list) and len(item) == 5:
            dataset, period, when, interval, role = item
            restored.append(fetch.ObjectSpec(
                symbol, str(dataset), str(period), date.fromisoformat(str(when)),
                interval, str(role),
            ))
        elif isinstance(item, Mapping):
            restored.append(_spec_from_json(item))
        else:
            raise BackfillPlanError("checkpoint plan item is invalid")
    return tuple(restored)


def run_backfill(
    output_dir: str | os.PathLike[str], *, symbol: str,
    from_month: str | date, to_month: str | date,
    transport: fetch.Transport | None = None,
    limits: BackfillLimits | None = None,
    wall_clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    monotonic_clock: Callable[[], float] = fetch.time.monotonic,
    sleeper: Callable[[float], None] = fetch.time.sleep,
    stop_requested: Callable[[], bool] | None = None,
    discover_bounds: bool = True,
    plan_override: Sequence[fetch.ObjectSpec] | None = None,
    enable_daily_gap_fill: bool = True,
) -> dict[str, Any]:
    """Run or resume one symbol/range. Network tests must inject FakeTransport."""
    if symbol not in core.ALLOWED_SYMBOLS:
        raise ValueError("symbol outside four-symbol Phase 1A universe")
    first = parse_month(from_month) if isinstance(from_month, str) else from_month
    last = parse_month(to_month) if isinstance(to_month, str) else to_month
    now = wall_clock().astimezone(timezone.utc)
    if first.day != 1 or last.day != 1 or first > last:
        raise ValueError("from/to must be ordered YYYY-MM values")
    if last > date(now.year, now.month, 1):
        raise ValueError("to month is in the future")

    limits = limits or BackfillLimits()
    fetch_limits = limits.as_fetch_limits()
    store = fetch.OutputStore(output_dir)
    checkpoint_file = store.safe_path(CHECKPOINT_PATH)

    # Resume uses the exact persisted plan, not a freshly time-dependent plan.
    if checkpoint_file.exists():
        checkpoint = store.read_json(CHECKPOINT_PATH)
        if (
            checkpoint.get("schema_version") != CHECKPOINT_SCHEMA_VERSION
            or checkpoint.get("symbol") != symbol
            or checkpoint.get("from") != first.strftime("%Y-%m")
            or checkpoint.get("to") != last.strftime("%Y-%m")
            or checkpoint.get("pipeline_version") != PIPELINE_VERSION
        ):
            raise BackfillPlanError("checkpoint schema, symbol or requested range mismatch")
        plan = list(_restore_plan(checkpoint))
        pending = list(checkpoint.get("pending_publication", []))
        sample = date.fromisoformat(checkpoint["sample_month"]) if checkpoint.get("sample_month") else None
        plan_hash = checkpoint.get("plan_sha256")
    else:
        if plan_override is not None:
            plan = list(plan_override)
            pending = []
            sample = _sample_month(first, last, now)
        else:
            built_plan, pending, sample = build_backfill_plan(symbol, first, last, now)
            plan = list(built_plan)
        if not plan or any(spec.symbol != symbol for spec in plan):
            raise BackfillPlanError("plan is empty or contains wrong symbol")
        plan_payload = {
            "symbol": symbol, "from": first.strftime("%Y-%m"), "to": last.strftime("%Y-%m"),
            "plan": [_plan_item(spec) for spec in plan], "pending_publication": pending,
            "sample_month": sample.isoformat() if sample else None,
        }
        plan_hash = _sha(json.dumps(plan_payload, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        checkpoint = {
            "schema_version": CHECKPOINT_SCHEMA_VERSION, "pipeline_version": PIPELINE_VERSION,
            "symbol": symbol, "from": first.strftime("%Y-%m"), "to": last.strftime("%Y-%m"),
            "plan_sha256": plan_hash, "plan": [_plan_item(spec) for spec in plan],
            "pending_publication": pending, "sample_month": sample.isoformat() if sample else None,
            "cursor": 0, "objects": [None for _ in plan],
            "gap_fills": [],
            "boundary_discovery": None,
            "created_at_utc": core.format_metadata_timestamp(now), "updated_at_utc": core.format_metadata_timestamp(now),
        }
    if len(checkpoint.get("objects", [])) != len(plan):
        raise BackfillPlanError("checkpoint object count differs from plan")
    plan = list(plan)
    objects = checkpoint["objects"]
    checkpoint.setdefault("gap_fills", [])
    pending = list(pending)
    tolerance = limits.daily_gap_fill_continuity_tolerance_pct
    premium_abs_tolerance = limits.daily_gap_fill_premium_abs_tolerance
    if not Decimal(str(tolerance)).is_finite() or not 0 <= tolerance <= 100:
        raise ValueError("daily gap-fill continuity tolerance must be finite and in 0..100 percent")
    if not Decimal(str(premium_abs_tolerance)).is_finite() or premium_abs_tolerance < 0:
        raise ValueError("premium absolute continuity tolerance must be finite and non-negative")

    # A resumed run may have completed monthly objects but not yet scheduled
    # daily gap fills (or the daily publication window may have opened meanwhile).
    if enable_daily_gap_fill:
        for index, spec in enumerate(list(plan)):
            record = objects[index]
            if isinstance(record, Mapping) and record.get("status") == "PRESENT_VERIFIED":
                _schedule_daily_gap_fills(
                    spec, store, plan, objects, checkpoint, pending, now,
                    symbol, first, last, sample, wall_clock(),
                )

    budget = fetch.RequestBudget(fetch_limits, clock=monotonic_clock, sleeper=sleeper)
    client = fetch.ArchiveHTTPClient(
        transport or fetch.UrllibTransport(), fetch_limits, budget, stop_requested=stop_requested,
    )
    # Per-run cache is deliberately ephemeral; the durable checkpoint stays compact.
    cache: dict[str, dict[str, Any]] = {}
    probes: list[dict[str, Any]] = []
    bytes_downloaded = 0
    started = wall_clock().astimezone(timezone.utc)
    run_status, stop_reason = "IN_PROGRESS", None

    try:
        if discover_bounds and not checkpoint.get("boundary_discovery"):
            scope_end = _last_publishable_month(now)
            anchor = min(last, scope_end)
            if anchor < SEARCH_FLOOR:
                anchor = SEARCH_FLOOR
            boundary = discover_klines_bounds(
                symbol, anchor, scope_end, client, wall_clock=wall_clock,
                probe_cache=cache, probes=probes,
            )
            checkpoint["boundary_discovery"] = _compact_boundary(boundary)
            checkpoint["updated_at_utc"] = core.format_metadata_timestamp(wall_clock())
            store.write_json(CHECKPOINT_PATH, checkpoint)

        objects = checkpoint["objects"]
        for index, spec in enumerate(plan):
            old = objects[index]
            if isinstance(old, Mapping) and old.get("status") in {"PRESENT_VERIFIED", "ABSENT_CONFIRMED"}:
                continue
            if stop_requested is not None and stop_requested():
                raise fetch.HostStop("operator stop instruction received")
            record, parsed = _fetch_verified(spec, client, cache, probes, limits, wall_clock)
            if record["status"] == "PRESENT_VERIFIED":
                assert parsed is not None
                if spec.role == "daily_gap_fill":
                    _apply_daily_gap_fill(
                        spec, parsed, record, store, checkpoint, tolerance,
                        premium_abs_tolerance,
                    )
                else:
                    _process(spec, parsed, record, store, checkpoint)
                bytes_downloaded += int(record.get("zip_bytes") or 0)
            elif spec.role == "daily_gap_fill" and record["status"] == "ABSENT_CONFIRMED":
                _mark_daily_gap_fill_absent(spec, record, checkpoint)
            objects[index] = _compact_object_record(spec, record)
            checkpoint["cursor"] = index + 1
            checkpoint["objects"] = objects
            checkpoint["updated_at_utc"] = core.format_metadata_timestamp(wall_clock())
            checkpoint["execution"] = {
                "started_at_utc": core.format_metadata_timestamp(started), "requests_used": budget.request_count,
                "bytes_downloaded": bytes_downloaded,
                "configured_max_requests": limits.max_requests,
                "configured_deadline_seconds": limits.deadline_seconds,
                "minimum_seconds_between_requests": limits.request_interval_seconds,
                "last_completed_object": spec.key,
            }
            store.write_json(CHECKPOINT_PATH, checkpoint)
            if enable_daily_gap_fill and spec.role == "primary_1h" and spec.period == "monthly":
                _schedule_daily_gap_fills(
                    spec, store, plan, objects, checkpoint, pending, now,
                    symbol, first, last, sample, wall_clock(),
                )
        run_status = "COMPLETE"
    except (
        fetch.RetryableStop, fetch.BudgetExceeded, fetch.HostStop, fetch.SecurityError,
        fetch.TransportFailure, fetch.PayloadTooLarge, BackfillIntegrityError, BackfillPlanError,
    ) as exc:
        run_status = "HALTED"
        stop_reason = f"{type(exc).__name__}: {exc}"
        checkpoint["updated_at_utc"] = core.format_metadata_timestamp(wall_clock())
        checkpoint["last_stop_reason"] = stop_reason
        checkpoint["last_execution"] = {
            "started_at_utc": core.format_metadata_timestamp(started),
            "finished_at_utc": core.format_metadata_timestamp(wall_clock()),
            "requests_used": budget.request_count, "bytes_downloaded": bytes_downloaded,
        }
        store.write_json(CHECKPOINT_PATH, checkpoint)
    except KeyboardInterrupt:
        run_status, stop_reason = "HALTED", "KEYBOARD_INTERRUPT"
        store.write_json(CHECKPOINT_PATH, checkpoint)

    gaps = _finalize_price(store, symbol)
    _finalize_funding(store, symbol)
    for spec, record in zip(plan, checkpoint["objects"]):
        if (
            isinstance(record, Mapping) and record.get("status") == "ABSENT_CONFIRMED"
            and spec.role != "daily_gap_fill"
        ):
            gap = record.get("gap") or {}
            gaps.append({
                "symbol": symbol, "dataset": spec.dataset,
                "period_start": spec.when.isoformat(), "date": gap.get("date"),
                "object_key": spec.key, "reason": gap.get("reason"),
                "status": record.get("status"),
                "source": "checksum_404", "classified": True,
            })

    arbitration = _arbitrate_sample(store, symbol, sample, plan, checkpoint["objects"])
    outputs = _outputs_manifest(store)
    coverage = _family_coverage(plan, checkpoint["objects"])
    generated = core.format_metadata_timestamp(wall_clock())
    series = _gate_series(outputs, checkpoint["objects"], gaps, plan)
    source_records = [dict(x) for x in checkpoint["objects"] if isinstance(x, Mapping)]
    anomalies = {
        "flagged_bucket_count": arbitration.get("flagged_bucket_count", 0),
        "reference_deviation_large_bucket_count": arbitration.get(
            "reference_deviation_large_bucket_count", 0
        ),
        "bucket_status_counts": arbitration.get("bucket_status_counts", {}),
    }
    metrics_profile_path = _metrics_profile_report_path(symbol)
    metrics_profile_file = store.safe_path(metrics_profile_path)
    metrics_profile_artifact = None
    if metrics_profile_file.exists():
        profile_bytes = metrics_profile_file.read_bytes()
        metrics_profile_artifact = {
            "path": metrics_profile_path, "bytes": len(profile_bytes),
            "sha256": _sha(profile_bytes),
        }
    gap_fill_report = [dict(item) for item in checkpoint.get("gap_fills", [])]
    for item in gap_fill_report:
        known_gaps_entry = {
            "symbol": symbol,
            "dataset": item.get("dataset"),
            "family": item.get("family"),
            "date": item.get("date"),
            "period_start": item.get("date"),
            "object_key": item.get("object_key"),
            "monthly_object_key": item.get("monthly_object_key"),
            "status": item.get("status"),
            "reason": "MISSING_1H_SOURCE_CANDLES",
            "missing_candles_original": len(item.get("requested_missing_open_times_ms", item.get("missing_open_times_ms", []))),
            "candles_filled": int(item.get("candles_added", 0) or 0),
            "remaining_missing_open_times_ms": list(item.get("remaining_missing_open_times_ms", [])),
            "classified": True,
        }
        gaps.append(known_gaps_entry)
    monthly_daily_conflicts = [
        {key: value for key, value in conflict.items()}
        | {"dataset": item.get("dataset"), "family": item.get("family"), "date": item.get("date")}
        for item in gap_fill_report for conflict in item.get("conflicts", [])
    ]
    gap_fill_anomalies = [
        {key: value for key, value in anomaly.items()}
        | {"dataset": item.get("dataset"), "family": item.get("family"), "date": item.get("date")}
        for item in gap_fill_report for anomaly in item.get("anomalies", [])
    ]
    manifest = {
        "schema_version": 1, "pipeline_version": PIPELINE_VERSION,
        "market": "USD_M", "contract_type": "USDT_M_PERPETUAL",
        "symbol": symbol, "symbols": [symbol],
        "requested_range": {"from": first.strftime("%Y-%m"), "to": last.strftime("%Y-%m")},
        "generated_at_utc": generated, "source_host": fetch.ALLOWED_HOST,
        "source_repository_readme_revision": None,
        "git_commit": os.environ.get("GITHUB_SHA"), "run_id": os.environ.get("GITHUB_RUN_ID"),
        "primary_source_interval": "1h", "boundary_discovery": checkpoint.get("boundary_discovery"),
        "family_coverage": coverage, "objects": source_records,
        "source_zip_count": sum(
            1 for x in source_records if x.get("status") == "PRESENT_VERIFIED"
            and x.get("source_zip_sha256")
        ),
        "outputs": outputs,
        "metrics_column_profiles": metrics_profile_artifact,
        "pending_publication": pending, "known_gaps": gaps, "anomalies": anomalies,
        "gap_fills": gap_fill_report,
        "monthly_daily_conflicts": monthly_daily_conflicts,
        "monthly_daily_conflict_count": len(monthly_daily_conflicts),
        "monthly_daily_conflict_keys": sorted({
            item.get("object_key") for gap in gap_fill_report
            if gap.get("conflicts") for item in [gap] if item.get("object_key")
        }),
        "gap_fill_anomalies": gap_fill_anomalies,
        "arbitration_sample": arbitration,
        "aggregation": {
            "price_1h_to_4h_1d": "exact complete UTC buckets; no partial bars or forward-fill",
            "metrics_5m_to_1h_4h_1d": "last/mean/sample_count/expected_count/per-column coverage",
            "funding": "event table plus candle buckets; no forward-fill or zero-rate imputation",
        },
        "parameters": {
            "daily_publication_delay_hours": DAILY_PUBLICATION_DELAY_HOURS,
            "monthly_publication_margin_hours": MONTHLY_PUBLICATION_MARGIN_HOURS,
            "arbitration_sample_policy": "middle publishable closed month; one month per symbol",
            "reference_tolerance_pct": REFERENCE_TOLERANCE_PCT,
            "archive_anomaly_threshold_pct": ARCHIVE_ANOMALY_THRESHOLD_PCT,
            "reference_large_deviation_threshold_pct": REFERENCE_LARGE_DEVIATION_THRESHOLD_PCT,
            "daily_gap_fill_continuity_tolerance_pct": tolerance,
            "daily_gap_fill_premium_abs_tolerance": premium_abs_tolerance,
            "daily_gap_fill_enabled": enable_daily_gap_fill,
            "metrics_5m_raw_saved": False, "source_zip_saved": False,
        },
        "safety_limits": {
            "http_method": "GET", "allowed_host": fetch.ALLOWED_HOST,
            "credentials_used": False, "trading_endpoints_used": False,
            "max_requests_per_execution": limits.max_requests,
            "deadline_seconds": limits.deadline_seconds,
            "minimum_seconds_between_requests": limits.request_interval_seconds,
            "timeout_seconds": limits.timeout_seconds, "max_zip_bytes": limits.max_zip_bytes,
            "max_redirects": limits.max_redirects, "concurrent_requests": 1,
        },
        "series": series,
    }
    gate = core.validate_usdm_manifest(
        {**manifest, "max_data_age_minutes": 72 * 60},
        now_utc=wall_clock().astimezone(timezone.utc),
    )
    if arbitration.get("status") == "MISMATCH_UNRESOLVED":
        gate["errors"].append("arbitration_sample_mismatch_unresolved")
        gate["status"] = "BLOCKED"
    if gaps:
        warning = f"classified_archive_or_aggregation_gaps:{len(gaps)}"
        if warning not in gate["warnings"]:
            gate["warnings"].append(warning)
        if gate["status"] == "CURRENT":
            gate["status"] = "DEGRADED"
    if metrics_profile_file.exists():
        for run in store.read_json(metrics_profile_path).get("runs", []):
            start_date, end_date = run.get("start_date"), run.get("end_date")
            for column, state in run.get("columns", {}).items():
                if state in {"EMPTY", "PARTIAL"}:
                    warning = f"metrics_column_{state.lower()}:{column}:{start_date}..{end_date}"
                    if warning not in gate["warnings"]:
                        gate["warnings"].append(warning)
                    if gate["status"] == "CURRENT":
                        gate["status"] = "DEGRADED"
    if pending and gate["status"] == "CURRENT":
        gate["status"] = "DEGRADED"
    manifest["data_gate_usdm"] = gate
    store.write_json(MANIFEST_PATH, manifest)
    store.write_json(GATE_JSON_PATH, gate)
    store.write_bytes(GATE_MD_PATH, _gate_markdown(gate, coverage))

    finished = core.format_metadata_timestamp(wall_clock())
    if run_status == "COMPLETE" and any(
        isinstance(x, Mapping) and x.get("status") == "ABSENT_CONFIRMED"
        for x in checkpoint["objects"]
    ):
        run_status = "COMPLETE_WITH_ABSENCES"
    checkpoint["updated_at_utc"] = finished
    checkpoint["last_execution"] = {
        "started_at_utc": core.format_metadata_timestamp(started), "finished_at_utc": finished,
        "requests_used": budget.request_count, "bytes_downloaded": bytes_downloaded,
        "status": run_status, "stop_reason": stop_reason,
    }
    store.write_json(CHECKPOINT_PATH, checkpoint)

    measured_paths = [item["path"] for item in outputs]
    measured_paths.extend([
        MANIFEST_PATH, CHECKPOINT_PATH, GATE_JSON_PATH, GATE_MD_PATH,
        _arbitration_report_path(symbol), _arbitration_inputs_path(symbol),
    ])
    if metrics_profile_file.exists():
        measured_paths.append(metrics_profile_path)
    file_sizes = []
    for relative in dict.fromkeys(measured_paths):
        file_path = store.safe_path(relative)
        if file_path.exists() and file_path.is_file():
            raw = file_path.read_bytes()
            file_sizes.append({
                "path": relative, "bytes": len(raw), "sha256": _sha(raw),
            })
    summary = {
        "schema_version": 1, "pipeline_version": PIPELINE_VERSION,
        "status": run_status, "symbol": symbol,
        "from": first.strftime("%Y-%m"), "to": last.strftime("%Y-%m"),
        "sample_month": sample.strftime("%Y-%m") if sample else None,
        "started_at_utc": core.format_metadata_timestamp(started), "finished_at_utc": finished,
        "requests_used": budget.request_count, "bytes_downloaded_this_execution": bytes_downloaded,
        "objects_in_plan": len(plan),
        "objects_verified_total": sum(
            1 for x in checkpoint["objects"] if isinstance(x, Mapping) and x.get("status") == "PRESENT_VERIFIED"
        ),
        "known_gap_count": len(gaps), "pending_publication_count": len(pending),
        "cursor": checkpoint.get("cursor", 0), "stop_reason": stop_reason,
        "data_gate_usdm": gate, "manifest_path": MANIFEST_PATH,
        "checkpoint_path": CHECKPOINT_PATH, "outputs": outputs,
        "output_file_sizes": file_sizes, "summary_self_size_excluded": True,
    }
    store.write_json(SUMMARY_PATH, summary)
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Local read-only USD-M archive backfill")
    parser.add_argument("--backfill", required=True, action="store_true")
    parser.add_argument("--symbol", required=True, choices=sorted(core.ALLOWED_SYMBOLS))
    parser.add_argument("--from", dest="from_month", required=True, type=parse_month)
    parser.add_argument("--to", dest="to_month", required=True, type=parse_month)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument(
        "--daily-gap-fill-continuity-tolerance-pct",
        type=float, default=DAILY_GAP_FILL_CONTINUITY_TOLERANCE_PCT,
        help="Maximum open/previous-close discontinuity accepted for a daily gap-fill candle (0..100 percent).",
    )
    parser.add_argument(
        "--daily-gap-fill-premium-abs-tolerance",
        type=float, default=DAILY_GAP_FILL_PREMIUM_ABS_TOLERANCE,
        help="Maximum absolute premium-index open/previous-close discontinuity accepted for daily gap fills.",
    )
    parser.add_argument("--disable-daily-gap-fill", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = run_backfill(
            args.output_dir, symbol=args.symbol,
            from_month=args.from_month, to_month=args.to_month,
            limits=BackfillLimits(
                daily_gap_fill_continuity_tolerance_pct=args.daily_gap_fill_continuity_tolerance_pct,
                daily_gap_fill_premium_abs_tolerance=args.daily_gap_fill_premium_abs_tolerance,
            ),
            enable_daily_gap_fill=not args.disable_daily_gap_fill,
        )
    except (ValueError, BackfillError, fetch.FetchError, core.ArchiveError) as exc:
        parser.exit(2, f"error: {type(exc).__name__}: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=False))
    return 0 if result["status"] in {"COMPLETE", "COMPLETE_WITH_ABSENCES"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
