#!/usr/bin/env python3
"""Bounded, read-only inventory of official Binance USD-M archive objects.

Uses only the Python standard library. It probes direct archive .CHECKSUM
sidecars on data.binance.vision; it never lists directories or uses a browser.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import statistics
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urljoin, urlparse
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

BASE_URL = "https://data.binance.vision/"
OUTPUT_PATH = Path("diagnostics/usdm-public-data-inventory.json")
USER_AGENT = "QuantLab-USD-M-public-data-inventory/1.0"

MAX_REQUESTS = 400
MIN_REQUEST_INTERVAL_SECONDS = 1.0
MAX_TOTAL_RUNTIME_SECONDS = 10 * 60
HTTP_TIMEOUT_SECONDS = 10
MAX_REDIRECTS = 3
MAX_CHECKSUM_BYTES = 4096
MAX_ARCHIVE_BYTES = 20 * 1024 * 1024
MAX_CSV_SAMPLE_BYTES = 2 * 1024 * 1024
MAX_SAMPLE_ROWS = 1000
ARCHIVE_SEARCH_START = date(2020, 1, 1)

SAMPLE_SYMBOLS = [
    {"symbol": "BTCUSDT", "role": "benchmark"},
    {"symbol": "ETHUSDT", "role": "large_cap_sample"},
    {"symbol": "SOLUSDT", "role": "liquid_alt_sample"},
    {"symbol": "DAMDUSDT", "role": "recent_contract_announced_2026-12-08"},
    {
        "symbol": "LITUSDT",
        "role": "ticker_reuse_delisted_incarnation_sample",
        "warning": (
            "LITUSDT was used by a retired Litentry contract and later reused "
            "for a different contract; archive paths alone do not identify "
            "the contract incarnation."
        ),
    },
]

PRICE_DATASETS = (
    "klines",
    "markPriceKlines",
    "indexPriceKlines",
    "premiumIndexKlines",
)
INTERVALS = ("1h", "4h", "1d")
SAMPLE_FAMILIES = (
    ("metrics", None),
    ("fundingRate", None),
    ("klines", "1h"),
    ("markPriceKlines", "1h"),
    ("indexPriceKlines", "1h"),
    ("premiumIndexKlines", "1h"),
)
KLINE_COLUMNS = [
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume", "ignore",
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def is_official_url(url: str) -> bool:
    parsed = urlparse(url)
    return (
        parsed.scheme == "https"
        and parsed.hostname == "data.binance.vision"
        and parsed.port in (None, 443)
        and parsed.username is None
        and parsed.password is None
    )


class NoRedirectHandler(HTTPRedirectHandler):
    """Expose redirects so every HTTP hop can be counted and rate-limited."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class RequestBudget:
    def __init__(
        self,
        max_requests: int = MAX_REQUESTS,
        min_interval: float = MIN_REQUEST_INTERVAL_SECONDS,
        max_runtime: float = MAX_TOTAL_RUNTIME_SECONDS,
        clock=time.monotonic,
        sleeper=time.sleep,
    ):
        self.max_requests = max_requests
        self.min_interval = min_interval
        self.max_runtime = max_runtime
        self.clock = clock
        self.sleeper = sleeper
        self.started = clock()
        self.last_request_at: float | None = None
        self.request_count = 0
        self.stop_reason: str | None = None

    def remaining_seconds(self) -> float:
        return max(0.0, self.max_runtime - (self.clock() - self.started))

    def acquire(self) -> bool:
        if self.request_count >= self.max_requests:
            self.stop_reason = "MAX_REQUESTS_REACHED"
            return False
        remaining = self.remaining_seconds()
        if remaining <= 0:
            self.stop_reason = "MAX_TOTAL_RUNTIME_REACHED"
            return False
        if self.last_request_at is not None:
            wait_seconds = self.min_interval - (self.clock() - self.last_request_at)
            if wait_seconds > 0:
                if wait_seconds >= remaining:
                    self.sleeper(remaining)
                    self.stop_reason = "MAX_TOTAL_RUNTIME_REACHED"
                    return False
                self.sleeper(wait_seconds)
        if self.remaining_seconds() <= 0:
            self.stop_reason = "MAX_TOTAL_RUNTIME_REACHED"
            return False
        self.request_count += 1
        self.last_request_at = self.clock()
        return True


class OfficialArchiveClient:
    """GET-only client with strict host, redirect, rate and request limits."""

    def __init__(self, budget: RequestBudget | None = None):
        self.budget = budget or RequestBudget()
        self.opener = build_opener(ProxyHandler({}), NoRedirectHandler())
        self.response_cache: dict[str, dict[str, Any]] = {}

    def get(self, url: str, max_bytes: int) -> dict[str, Any]:
        if not is_official_url(url):
            return {
                "http_status": None, "error": "NON_OFFICIAL_URL_REFUSED",
                "bytes": 0, "data": None, "final_url": url,
            }
        current_url = url
        for redirect_count in range(MAX_REDIRECTS + 1):
            if not is_official_url(current_url):
                return {
                    "http_status": None,
                    "error": "REDIRECT_OUTSIDE_OFFICIAL_HOST_REFUSED",
                    "bytes": 0, "data": None, "final_url": current_url,
                }
            if not self.budget.acquire():
                return {
                    "http_status": None,
                    "error": self.budget.stop_reason or "REQUEST_BUDGET_EXHAUSTED",
                    "bytes": 0, "data": None, "final_url": current_url,
                }
            request = Request(
                current_url,
                headers={"User-Agent": USER_AGENT, "Accept": "*/*"},
                method="GET",
            )
            timeout = min(HTTP_TIMEOUT_SECONDS, max(0.1, self.budget.remaining_seconds()))
            try:
                with self.opener.open(request, timeout=timeout) as response:
                    payload = response.read(max_bytes + 1)
                    if len(payload) > max_bytes:
                        return {
                            "http_status": response.status, "error": "SIZE_LIMIT_EXCEEDED",
                            "bytes": len(payload), "data": None, "final_url": current_url,
                        }
                    return {
                        "http_status": response.status, "error": None,
                        "bytes": len(payload), "data": payload, "final_url": current_url,
                    }
            except HTTPError as exc:
                status = exc.code
                location = exc.headers.get("Location") if exc.headers else None
                try:
                    exc.close()
                except Exception:
                    pass
                if status in {301, 302, 303, 307, 308} and location:
                    if redirect_count >= MAX_REDIRECTS:
                        return {
                            "http_status": status, "error": "MAX_REDIRECTS_REACHED",
                            "bytes": 0, "data": None, "final_url": current_url,
                        }
                    target = urljoin(current_url, location)
                    if not is_official_url(target):
                        return {
                            "http_status": status,
                            "error": "REDIRECT_OUTSIDE_OFFICIAL_HOST_REFUSED",
                            "bytes": 0, "data": None, "final_url": target,
                        }
                    current_url = target
                    continue
                return {
                    "http_status": status, "error": f"HTTP_{status}",
                    "bytes": 0, "data": None, "final_url": current_url,
                }
            except (URLError, TimeoutError, OSError) as exc:
                return {
                    "http_status": None, "error": f"{type(exc).__name__}: {exc}"[:500],
                    "bytes": 0, "data": None, "final_url": current_url,
                }
        return {
            "http_status": None, "error": "REDIRECT_LOOP",
            "bytes": 0, "data": None, "final_url": current_url,
        }


def build_series_specs() -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = []
    for symbol_info in SAMPLE_SYMBOLS:
        symbol = symbol_info["symbol"]
        specs.append({
            "symbol": symbol, "dataset": "metrics", "period": "daily",
            "interval": None, "family": "metrics",
        })
        specs.append({
            "symbol": symbol, "dataset": "fundingRate", "period": "monthly",
            "interval": None, "family": "fundingRate",
        })
        for dataset in PRICE_DATASETS:
            for interval in INTERVALS:
                specs.append({
                    "symbol": symbol, "dataset": dataset, "period": "daily",
                    "interval": interval, "family": dataset,
                })
    return specs


def search_range(period: str, today_utc: date | None = None) -> tuple[int, int]:
    today = today_utc or datetime.now(timezone.utc).date()
    if period == "monthly":
        end_month = date(today.year, today.month, 1) - timedelta(days=1)
        return (
            ARCHIVE_SEARCH_START.year * 12,
            end_month.year * 12 + end_month.month - 1,
        )
    return ARCHIVE_SEARCH_START.toordinal(), (today - timedelta(days=1)).toordinal()


def index_to_date(index: int, period: str = "daily") -> date:
    if period == "monthly":
        year, month_zero = divmod(index, 12)
        return date(year, month_zero + 1, 1)
    return date.fromordinal(index)


def date_label(value: date, period: str) -> str:
    return value.strftime("%Y-%m" if period == "monthly" else "%Y-%m-%d")


def object_key(spec: dict[str, Any], value: date) -> str:
    symbol = spec["symbol"]
    dataset = spec["dataset"]
    period = spec["period"]
    label = date_label(value, period)
    if dataset in PRICE_DATASETS:
        interval = spec["interval"]
        filename = f"{symbol}-{interval}-{label}.zip"
        folder = f"data/futures/um/{period}/{dataset}/{symbol}/{interval}"
    elif dataset == "metrics":
        filename = f"{symbol}-metrics-{label}.zip"
        folder = f"data/futures/um/daily/metrics/{symbol}"
    elif dataset == "fundingRate":
        filename = f"{symbol}-fundingRate-{label}.zip"
        folder = f"data/futures/um/monthly/fundingRate/{symbol}"
    else:
        raise ValueError(f"Unsupported dataset: {dataset}")
    return f"{folder}/{filename}"


def checksum_url(key: str) -> str:
    return BASE_URL + quote(key + ".CHECKSUM", safe="/-_.")


def archive_url(key: str) -> str:
    return BASE_URL + quote(key, safe="/-_.")


def extract_checksum(content: bytes | str, archive_filename: str) -> str | None:
    text = content.decode("utf-8", errors="replace") if isinstance(content, bytes) else content
    matches = re.findall(r"\b([0-9a-fA-F]{64})\b", text)
    if not matches:
        return None
    for line in text.splitlines():
        if archive_filename in line:
            match = re.search(r"\b([0-9a-fA-F]{64})\b", line)
            if match:
                return match.group(1).lower()
    return matches[0].lower()


def probe_date(
    spec: dict[str, Any],
    value: date,
    client: OfficialArchiveClient,
) -> dict[str, Any]:
    key = object_key(spec, value)
    url = checksum_url(key)
    if url in client.response_cache:
        response = client.response_cache[url]
    else:
        response = client.get(url, MAX_CHECKSUM_BYTES)
        client.response_cache[url] = response
    status = response.get("http_status")
    exists = status == 200
    return {
        "date": date_label(value, spec["period"]),
        "object_key": key,
        "checksum_url": url,
        "http_status": status,
        "exists": exists,
        "missing_404": status == 404,
        "sha256": (
            extract_checksum(response.get("data") or b"", PurePosixPath(key).name)
            if exists else None
        ),
        "error": response.get("error"),
    }


def initial_boundary_states(
    record: dict[str, Any],
    anchor_probes: list[tuple[int, dict[str, Any]]],
    scope_low: int,
    scope_high: int,
) -> list[dict[str, Any]]:
    """Create first/last bisection states from observed false/true anchors."""
    record.setdefault("first_boundary_status", "NOT_SEARCHED")
    record.setdefault("last_boundary_status", "NOT_SEARCHED")
    record.setdefault("first_available_date_in_scope", None)
    record.setdefault("last_available_date_in_scope", None)
    ordered = sorted(anchor_probes, key=lambda item: item[0])
    valid = [(idx, probe) for idx, probe in ordered if probe["http_status"] in (200, 404)]
    positive_positions = [i for i, (_, probe) in enumerate(valid) if probe["exists"]]
    states: list[dict[str, Any]] = []

    if not valid or not positive_positions:
        record["first_boundary_status"] = "NO_EXISTENCE_AT_ANCHOR_DATES"
        record["last_boundary_status"] = "NO_EXISTENCE_AT_ANCHOR_DATES"
        return states

    first_pos = positive_positions[0]
    first_idx, first_probe = valid[first_pos]
    if first_idx == scope_low:
        record["first_available_date_in_scope"] = first_probe["date"]
        record["first_boundary_status"] = "SEARCH_SCOPE_START_PRESENT"
    elif first_pos > 0:
        left_idx, _ = valid[first_pos - 1]
        states.append({
            "boundary": "first", "left": left_idx, "right": first_idx,
            "status": "IN_PROGRESS",
        })
    else:
        record["first_boundary_status"] = "NO_FALSE_ANCHOR_BEFORE_PRESENT_DATE"

    last_pos = positive_positions[-1]
    last_idx, last_probe = valid[last_pos]
    if last_idx == scope_high:
        record["last_available_date_in_scope"] = last_probe["date"]
        record["last_boundary_status"] = "SEARCH_SCOPE_END_PRESENT"
    elif last_pos < len(valid) - 1:
        right_idx, _ = valid[last_pos + 1]
        states.append({
            "boundary": "last", "left": last_idx, "right": right_idx,
            "status": "IN_PROGRESS",
        })
    else:
        record["last_boundary_status"] = "NO_FALSE_ANCHOR_AFTER_PRESENT_DATE"

    return states


def advance_boundary_state(state: dict[str, Any], exists: bool) -> bool:
    """Consume one binary-search observation; return True when boundary resolved."""
    left = state["left"]
    right = state["right"]
    if right - left <= 1:
        state["status"] = "EXACT"
        return True
    middle = (left + right) // 2
    if state["boundary"] == "first":
        if exists:
            state["right"] = middle
        else:
            state["left"] = middle
    else:
        if exists:
            state["left"] = middle
        else:
            state["right"] = middle
    if state["right"] - state["left"] <= 1:
        state["status"] = "EXACT"
        return True
    return False


def _time_to_ms(value: str) -> int | None:
    item = (value or "").strip()
    if not item:
        return None
    if re.fullmatch(r"-?\d+(?:\.\d+)?", item):
        number = float(item)
        digits = len(item.split(".")[0].lstrip("-"))
        if digits >= 16:
            return int(number / 1000)
        if digits >= 13:
            return int(number)
        if digits >= 10:
            return int(number * 1000)
        return None
    try:
        normalized = item.replace("Z", "+00:00")
        if len(normalized) == 10:
            parsed = datetime.fromisoformat(normalized).replace(tzinfo=timezone.utc)
        else:
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() * 1000)
    except ValueError:
        return None


def infer_resolution_ms(timestamps: list[str]) -> int | None:
    parsed = sorted({
        value for item in timestamps if (value := _time_to_ms(item)) is not None
    })
    deltas = [right - left for left, right in zip(parsed, parsed[1:]) if right > left]
    return int(statistics.median(deltas)) if deltas else None


def inspect_csv_sample(zip_bytes: bytes, dataset: str) -> dict[str, Any]:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        members = [
            info for info in archive.infolist()
            if not info.is_dir() and info.filename.lower().endswith((".csv", ".txt"))
        ]
        if not members:
            return {
                "inspection_status": "NO_CSV_MEMBER",
                "member_names": archive.namelist()[:20],
            }
        member = members[0]
        if member.file_size > 100 * 1024 * 1024:
            return {
                "inspection_status": "UNCOMPRESSED_MEMBER_TOO_LARGE",
                "member_name": member.filename,
                "uncompressed_size_bytes": member.file_size,
            }
        with archive.open(member, "r") as stream:
            raw = stream.read(MAX_CSV_SAMPLE_BYTES + 1)
    sample_truncated = len(raw) > MAX_CSV_SAMPLE_BYTES
    raw = raw[:MAX_CSV_SAMPLE_BYTES]
    text = raw.decode("utf-8-sig", errors="replace")
    first_line = next((line for line in text.splitlines() if line.strip()), "")
    try:
        dialect = csv.Sniffer().sniff(first_line, delimiters=",\t;")
    except csv.Error:
        dialect = csv.excel
    rows = [
        row for row in csv.reader(io.StringIO(text), dialect)
        if row and any(cell.strip() for cell in row)
    ][:MAX_SAMPLE_ROWS + 1]
    if not rows:
        return {
            "inspection_status": "EMPTY_CSV",
            "member_name": member.filename,
            "column_count": 0,
            "sample_rows_examined": 0,
            "sample_bytes_read": len(raw),
        }

    known_headers = {
        "create_time", "calc_time", "fundingtime", "funding_time",
        "open_time", "opentime", "timestamp", "time",
    }
    header_present = bool({cell.strip().lower() for cell in rows[0]} & known_headers)
    data_rows = rows[1:] if header_present else rows
    if header_present:
        columns = [cell.strip() for cell in rows[0]]
        columns_source = "observed_csv_header"
    elif dataset == "klines" and max(map(len, data_rows), default=0) == 12:
        columns = KLINE_COLUMNS
        columns_source = "binance_public_data_readme_positional_schema"
    else:
        width = max(map(len, data_rows), default=0)
        columns = [f"column_{i}" for i in range(width)]
        columns_source = "positional_unconfirmed"

    time_column: str | None = None
    timestamp_values: list[str] = []
    lowered_columns = [name.lower() for name in columns]
    for candidate in (
        "create_time", "calc_time", "fundingtime", "funding_time",
        "timestamp", "time", "open_time", "opentime",
    ):
        if candidate in lowered_columns:
            column_index = lowered_columns.index(candidate)
            timestamp_values = [
                row[column_index] for row in data_rows if len(row) > column_index
            ]
            if sum(_time_to_ms(value) is not None for value in timestamp_values[:100]) >= 2:
                time_column = columns[column_index]
                break
    if time_column is None and dataset in PRICE_DATASETS and data_rows:
        timestamp_values = [row[0] for row in data_rows if row]
        if sum(_time_to_ms(value) is not None for value in timestamp_values[:100]) >= 2:
            time_column = columns[0] if columns else "column_0"

    resolution_ms = infer_resolution_ms(timestamp_values)
    return {
        "inspection_status": "OK",
        "member_name": member.filename,
        "header_present": header_present,
        "columns": columns,
        "columns_source": columns_source,
        "column_count": len(columns),
        "sample_rows_examined": len(data_rows),
        "sample_rows_preview": data_rows[:3],
        "sample_bytes_read": len(raw),
        "sample_truncated": sample_truncated or len(data_rows) >= MAX_SAMPLE_ROWS,
        "timestamp_column": time_column,
        "median_observed_interval_ms": resolution_ms,
        "median_observed_interval_seconds": (
            round(resolution_ms / 1000, 3) if resolution_ms is not None else None
        ),
    }


def sample_checksum_targets(
    records: list[dict[str, Any]],
    client: OfficialArchiveClient,
) -> list[dict[str, Any]]:
    targets: list[dict[str, Any]] = []
    for dataset, interval in SAMPLE_FAMILIES:
        candidates = [
            record for record in records
            if record["dataset"] == dataset and record["interval"] == interval
        ]
        candidates.sort(
            key=lambda item: next(
                (i for i, symbol in enumerate(SAMPLE_SYMBOLS)
                 if symbol["symbol"] == item["symbol"]),
                len(SAMPLE_SYMBOLS),
            )
        )
        selected: tuple[dict[str, Any], str] | None = None
        for record in candidates:
            possible_dates = []
            if record.get("last_available_date_in_scope"):
                possible_dates.append(record["last_available_date_in_scope"])
            possible_dates.extend(
                item["date"] for item in record.get("date_probes", [])
                if item.get("exists")
            )
            for label in dict.fromkeys(possible_dates):
                value = (
                    datetime.strptime(label, "%Y-%m").date()
                    if record["period"] == "monthly"
                    else datetime.strptime(label, "%Y-%m-%d").date()
                )
                key = object_key(record, value)
                cached = client.response_cache.get(checksum_url(key))
                if cached and cached.get("http_status") == 200:
                    selected = (record, label)
                    break
            if selected:
                break

        if selected is None:
            targets.append({
                "dataset": dataset, "sample_interval": interval,
                "verification_status": "NO_AVAILABLE_CHECKSUM_SAMPLE",
                "zip_download_attempted": False,
            })
            continue

        record, label = selected
        value = (
            datetime.strptime(label, "%Y-%m").date()
            if record["period"] == "monthly"
            else datetime.strptime(label, "%Y-%m-%d").date()
        )
        key = object_key(record, value)
        checksum_response = client.response_cache[checksum_url(key)]
        expected = extract_checksum(
            checksum_response.get("data") or b"", PurePosixPath(key).name
        )
        target: dict[str, Any] = {
            "dataset": dataset, "sample_interval": interval,
            "symbol": record["symbol"], "period": record["period"],
            "sample_date": label, "object_key": key,
            "checksum_url": checksum_url(key), "archive_url": archive_url(key),
            "checksum_http_status": checksum_response.get("http_status"),
            "expected_sha256": expected, "observed_sha256": None,
            "archive_size_bytes": None, "zip_download_attempted": False,
            "verification_status": "NOT_VERIFIED", "error": None,
        }
        if expected is None:
            target["error"] = "CHECKSUM_SIDECAR_HAS_NO_SHA256"
            targets.append(target)
            continue

        archive_response = client.get(archive_url(key), MAX_ARCHIVE_BYTES)
        target["zip_download_attempted"] = True
        target["archive_http_status"] = archive_response.get("http_status")
        target["archive_size_bytes"] = archive_response.get("bytes")
        if archive_response.get("data") is None:
            target["error"] = archive_response.get("error")
            targets.append(target)
            continue

        observed = hashlib.sha256(archive_response["data"]).hexdigest()
        target["observed_sha256"] = observed
        target["verification_status"] = "VERIFIED" if observed == expected else "MISMATCH"
        if observed != expected:
            target["error"] = "SHA256_MISMATCH"
        else:
            try:
                target["sample_inspection"] = inspect_csv_sample(
                    archive_response["data"], dataset
                )
            except (zipfile.BadZipFile, OSError, csv.Error) as exc:
                target["sample_inspection"] = {"inspection_status": "INSPECTION_ERROR"}
                target["error"] = f"{type(exc).__name__}: {exc}"[:500]
        targets.append(target)
    return targets


def run_inventory(client: OfficialArchiveClient | None = None) -> dict[str, Any]:
    started = utc_now()
    inventory_client = client or OfficialArchiveClient()
    today = datetime.now(timezone.utc).date()
    records: list[dict[str, Any]] = []
    search_states: list[dict[str, Any]] = []

    for spec in build_series_specs():
        low, high = search_range(spec["period"], today)
        if high < low:
            high = low
        middle = (low + high) // 2
        record: dict[str, Any] = {
            **spec,
            "search_scope_start": date_label(index_to_date(low, spec["period"]), spec["period"]),
            "search_scope_end": date_label(index_to_date(high, spec["period"]), spec["period"]),
            "anchor_sample_dates": [],
            "date_probes": [],
            "missing_dates_404": [],
            "first_available_date_in_scope": None,
            "last_available_date_in_scope": None,
            "first_boundary_status": "NOT_SEARCHED",
            "last_boundary_status": "NOT_SEARCHED",
            "boundary_search_complete": False,
            "continuity_sample_status": "NOT_CHECKED",
        }
        anchors: list[tuple[int, dict[str, Any]]] = []
        for index in dict.fromkeys((low, middle, high)):
            probe = probe_date(spec, index_to_date(index, spec["period"]), inventory_client)
            record["date_probes"].append(probe)
            record["anchor_sample_dates"].append(probe["date"])
            if probe["missing_404"]:
                record["missing_dates_404"].append(probe["date"])
            anchors.append((index, probe))

        if any(item[1]["http_status"] not in (200, 404) for item in anchors):
            record["continuity_sample_status"] = "ANCHOR_SAMPLE_ERROR"
        elif any(item[1]["missing_404"] for item in anchors):
            record["continuity_sample_status"] = "GAP_AT_ANCHOR_SAMPLE"
        else:
            record["continuity_sample_status"] = "ANCHOR_SAMPLES_PRESENT"

        states = initial_boundary_states(record, anchors, low, high)
        for state in states:
            state["record"] = record
            state["period"] = spec["period"]
            search_states.append(state)
        records.append(record)

    # Round-robin bisection prevents a few long histories from consuming the
    # entire request budget before every symbol/family has initial evidence.
    search_request_ceiling = max(0, MAX_REQUESTS - len(SAMPLE_FAMILIES))
    while search_states and inventory_client.budget.request_count < search_request_ceiling:
        progressed = False
        for state in search_states:
            if state["status"] != "IN_PROGRESS":
                continue
            if inventory_client.budget.request_count >= search_request_ceiling:
                break
            left, right = state["left"], state["right"]
            if right - left <= 1:
                state["status"] = "EXACT"
                continue
            middle = (left + right) // 2
            record = state["record"]
            probe = probe_date(
                record, index_to_date(middle, state["period"]), inventory_client
            )
            if not any(item["date"] == probe["date"] for item in record["date_probes"]):
                record["date_probes"].append(probe)
                if probe["missing_404"]:
                    record["missing_dates_404"].append(probe["date"])
            if probe["http_status"] not in (200, 404):
                state["status"] = "SEARCH_INTERRUPTED_HTTP_OR_BUDGET_ERROR"
                continue
            advance_boundary_state(state, probe["exists"])
            progressed = True
            if state["status"] == "EXACT":
                if state["boundary"] == "first":
                    record["first_available_date_in_scope"] = date_label(
                        index_to_date(state["right"], state["period"]), state["period"]
                    )
                    record["first_boundary_status"] = "EXACT"
                else:
                    record["last_available_date_in_scope"] = date_label(
                        index_to_date(state["left"], state["period"]), state["period"]
                    )
                    record["last_boundary_status"] = "EXACT"
        if not progressed:
            break

    for state in search_states:
        if state["status"] == "IN_PROGRESS":
            state["status"] = (
                "INCOMPLETE_REQUEST_OR_TIME_BUDGET"
                if inventory_client.budget.stop_reason
                or inventory_client.budget.request_count >= search_request_ceiling
                else "INCOMPLETE"
            )
        record = state["record"]
        if state["boundary"] == "first" and record["first_boundary_status"] == "NOT_SEARCHED":
            record["first_boundary_status"] = state["status"]
        elif state["boundary"] == "last" and record["last_boundary_status"] == "NOT_SEARCHED":
            record["last_boundary_status"] = state["status"]

    for record in records:
        record["date_probes"].sort(key=lambda item: item["date"])
        record["missing_dates_404"] = sorted(set(record["missing_dates_404"]))
        record["boundary_search_complete"] = (
            record["first_boundary_status"] in {"EXACT", "SEARCH_SCOPE_START_PRESENT"}
            and record["last_boundary_status"] in {"EXACT", "SEARCH_SCOPE_END_PRESENT"}
        )

    checksums = sample_checksum_targets(records, inventory_client)
    completed = utc_now()
    unresolved_boundaries = sum(not record["boundary_search_complete"] for record in records)
    continuity_gaps = sum(
        record["continuity_sample_status"] in {"GAP_AT_ANCHOR_SAMPLE", "ANCHOR_SAMPLE_ERROR"}
        for record in records
    )
    checksum_failures = sum(item["verification_status"] != "VERIFIED" for item in checksums)
    budget_reached = (
        inventory_client.budget.request_count >= MAX_REQUESTS
        or inventory_client.budget.stop_reason in {
            "MAX_REQUESTS_REACHED", "MAX_TOTAL_RUNTIME_REACHED"
        }
    )
    status = (
        "COMPLETE"
        if unresolved_boundaries == 0 and continuity_gaps == 0
        and checksum_failures == 0 and not budget_reached
        else "PARTIAL"
    )
    return {
        "schema_version": 2,
        "inventory_type": "usdm_archive_checksum_binary_search",
        "status": status,
        "started_at_utc": started,
        "finished_at_utc": completed,
        "source": BASE_URL,
        "method": (
            "GET direct object .CHECKSUM sidecars; binary search within the "
            "official helper coverage window; no directory listing or browser"
        ),
        "search_scope": {
            "start": ARCHIVE_SEARCH_START.isoformat(),
            "daily_end_policy": "previous UTC calendar day",
            "monthly_end_policy": "previous complete UTC calendar month",
            "note": (
                "First/last dates are reported within this explicit search scope; "
                "the scope does not assert that no older archive exists."
            ),
        },
        "safety_limits": {
            "secrets_used": False,
            "credentials_used": False,
            "http_method": "GET",
            "allowed_host": "data.binance.vision",
            "user_agent": USER_AGENT,
            "max_requests_total_including_redirect_hops": MAX_REQUESTS,
            "requests_used": inventory_client.budget.request_count,
            "minimum_seconds_between_http_requests": MIN_REQUEST_INTERVAL_SECONDS,
            "max_total_runtime_seconds": MAX_TOTAL_RUNTIME_SECONDS,
            "per_http_request_timeout_seconds": HTTP_TIMEOUT_SECONDS,
            "max_redirects_per_url": MAX_REDIRECTS,
            "redirects_outside_data_binance_vision_allowed": False,
            "max_checksum_bytes": MAX_CHECKSUM_BYTES,
            "max_archive_zip_bytes": MAX_ARCHIVE_BYTES,
            "max_csv_sample_bytes": MAX_CSV_SAMPLE_BYTES,
            "one_zip_max_per_logical_family": True,
            "directory_listing_used": False,
            "browser_or_external_dependency_used": False,
        },
        "sample_symbols": SAMPLE_SYMBOLS,
        "series_count": len(records),
        "boundary_searches_incomplete": unresolved_boundaries,
        "continuity_gaps_at_anchor_samples": continuity_gaps,
        "checksum_sample_count": len(checksums),
        "checksum_verification_failures": checksum_failures,
        "request_budget_stop_reason": inventory_client.budget.stop_reason,
        "series": records,
        "checksum_samples": checksums,
        "interpretation_notes": [
            "An HTTP 404 for a .CHECKSUM sidecar is recorded as a missing archive date.",
            "Only HTTP 200 sidecars count as present; timeouts, refused redirects and 5xx responses are errors, not missing data.",
            "The binary search assumes an ordered availability boundary; all tested dates, including midpoint gaps, remain recorded for continuity review.",
            "A binary search stopped by the request/time budget is marked incomplete and is not reported as an exact boundary.",
            "The search window starts on 2020-01-01 to match the official helper README defaults; dates before that scope are not ruled out.",
            "LITUSDT is a reused ticker; its old and new contract incarnations must not be joined using the symbol alone.",
            "Metrics and fundingRate schemas/semantics are retained as observed; undocumented columns are not inferred.",
            "At most one ZIP per logical family is downloaded: metrics, fundingRate, and the four kline families at 1h.",
        ],
    }


def main() -> int:
    try:
        report = run_inventory()
    except Exception as exc:
        report = {
            "schema_version": 2,
            "inventory_type": "usdm_archive_checksum_binary_search",
            "status": "ERROR",
            "started_at_utc": utc_now(),
            "finished_at_utc": utc_now(),
            "source": BASE_URL,
            "errors": [f"{type(exc).__name__}: {exc}"[:1000]],
        }
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(json.dumps({
        "status": report.get("status"),
        "series_count": report.get("series_count"),
        "requests_used": report.get("safety_limits", {}).get("requests_used"),
        "incomplete_boundaries": report.get("boundary_searches_incomplete"),
        "checksum_samples": report.get("checksum_sample_count"),
        "artifact_file": str(OUTPUT_PATH),
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
