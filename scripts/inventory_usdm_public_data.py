#!/usr/bin/env python3
"""Read-only, bounded inventory of Binance's public USD-M archive listing.

The script uses the official data.binance.vision website UI for prefix listings.
It does not call the undocumented/unsupported regional S3 listing hostname
or any Futures REST API. It downloads at most one representative ZIP
per logical dataset solely to verify one published SHA-256 checksum and inspect
a small CSV sample.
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
from datetime import datetime, timezone
from pathlib import PurePosixPath
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urljoin, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener
from pathlib import Path
from typing import Any

BASE_URL = "https://data.binance.vision/"
OUTPUT_PATH = Path("diagnostics/usdm-public-data-inventory.json")
USER_AGENT = "QuantLab-USD-M-public-data-inventory/1.0"
LIST_DELAY_SECONDS = 1.5
MAX_PAGES_PER_PREFIX = 4
MAX_TOTAL_PAGES = 180
MAX_TOTAL_RUNTIME_SECONDS = 5 * 60
MAX_ARCHIVE_BYTES = 20 * 1024 * 1024
MAX_CHECKSUM_BYTES = 32 * 1024
MAX_SAMPLE_ROWS = 3000
NAVIGATION_TIMEOUT_MS = 12_000
HTTP_TIMEOUT_SECONDS = 10
LISTING_RENDER_WAIT_MS = 1000

SAMPLE_SYMBOLS = [
    {"symbol": "BTCUSDT", "role": "benchmark"},
    {"symbol": "SOLUSDT", "role": "liquid_alt_sample"},
    {"symbol": "DAMDUSDT", "role": "recent_contract_announced_2026-12-08"},
    {
        "symbol": "LITUSDT",
        "role": "ticker_reuse_delisted_incarnation_sample",
        "warning": (
            "LITUSDT was used by a retired Litentry contract and later reused "
            "for a different Lighter contract; the archive path alone does "
            "not identify the contract incarnation."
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

METRICS_COLUMNS = [
    "create_time",
    "symbol",
    "sum_open_interest",
    "sum_open_interest_value",
    "count_toptrader_long_short_ratio",
    "sum_toptrader_long_short_ratio",
    "count_long_short_ratio",
    "sum_taker_long_short_vol_ratio",
]

KLINE_COLUMNS = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
    "ignore",
]

# USD-M mark/index/premium kline REST responses are 12-position arrays.
# Binance documents most non-price fields as Ignore. Names are positional and
# do not imply that the archive CSV itself contains a header row.
AUX_KLINE_COLUMNS = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "ignore_5",
    "close_time",
    "ignore_7",
    "ignore_8",
    "ignore_9",
    "ignore_10",
    "ignore_11",
]

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def listing_url(prefix: str) -> str:
    normalized = prefix.lstrip("/")
    return BASE_URL + "?prefix=" + quote(normalized, safe="/")

def build_prefix_specs() -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = []
    for symbol_info in SAMPLE_SYMBOLS:
        symbol = symbol_info["symbol"]
        specs.append({
            "symbol": symbol,
            "dataset": "metrics",
            "period": "daily",
            "interval": None,
            "prefix": f"data/futures/um/daily/metrics/{symbol}/",
        })
        for period in ("daily", "monthly"):
            specs.append({
                "symbol": symbol,
                "dataset": "fundingRate",
                "period": period,
                "interval": None,
                "prefix": f"data/futures/um/{period}/fundingRate/{symbol}/",
            })
        for dataset in PRICE_DATASETS:
            for period in ("daily", "monthly"):
                for interval in INTERVALS:
                    specs.append({
                        "symbol": symbol,
                        "dataset": dataset,
                        "period": period,
                        "interval": interval,
                        "prefix": (
                            f"data/futures/um/{period}/{dataset}/{symbol}/{interval}/"
                        ),
                    })
    return specs

def _is_zip_filename(value: str) -> bool:
    name = unquote(PurePosixPath(urlparse(value).path).name or value).strip()
    return name.lower().endswith(".zip") and not name.lower().endswith(".zip.checksum")

def extract_listing_links(anchors: list[dict[str, Any]], current_url: str) -> tuple[set[str], str | None]:
    files: set[str] = set()
    next_url: str | None = None
    for anchor in anchors:
        text = (anchor.get("text") or "").strip()
        href = (anchor.get("href") or "").strip()
        rel = (anchor.get("rel") or "").lower()
        title = (anchor.get("title") or "").lower()
        absolute = urljoin(current_url, href) if href else ""
        if href and _is_zip_filename(absolute):
            path_name = unquote(PurePosixPath(urlparse(absolute).path).name)
            if path_name.lower().endswith(".zip"):
                files.add(path_name)
        elif _is_zip_filename(text):
            files.add(unquote(PurePosixPath(text).name))
        label = " ".join((text.lower(), rel, title))
        if href and urlparse(absolute).hostname == "data.binance.vision" and (
            "next" in label
            or rel == "next"
            or "marker=" in absolute.lower()
            or "continuation-token=" in absolute.lower()
        ):
            if absolute != current_url:
                next_url = absolute
    return files, next_url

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
        timestamp for value in timestamps
        if (timestamp := _time_to_ms(value)) is not None
    })
    deltas = [right - left for left, right in zip(parsed, parsed[1:]) if right > left]
    if not deltas:
        return None
    return int(statistics.median(deltas))

def columns_for_dataset(dataset: str, field_count: int) -> tuple[list[str] | None, str]:
    if dataset == "metrics":
        return (METRICS_COLUMNS[:field_count], "issue_211_sample_schema")
    if dataset == "klines":
        return (KLINE_COLUMNS[:field_count], "binance_public_data_readme")
    if dataset in {"markPriceKlines", "indexPriceKlines", "premiumIndexKlines"}:
        return (AUX_KLINE_COLUMNS[:field_count], "binance_usdm_rest_positional_schema")
    return (None, "not_formally_documented")

def detect_header(first_row: list[str]) -> bool:
    normalized = {cell.strip().lower() for cell in first_row}
    known = {
        "create_time", "symbol", "fundingtime", "funding_time",
        "open_time", "opentime", "timestamp", "time", "calc_time", "calctime",
    }
    return bool(normalized & known)

def _sample_timestamp_column(
    rows: list[list[str]], columns: list[str] | None, header_present: bool, dataset: str
) -> tuple[str | None, list[str]]:
    if not rows:
        return None, []
    start = 1 if header_present else 0
    body = rows[start:]
    normalized = [name.lower() for name in columns or []]
    candidates: list[int] = []
    for name in (
        "create_time", "fundingtime", "funding_time", "calc_time",
        "calctime", "timestamp", "time", "open_time",
    ):
        if name in normalized:
            candidates.append(normalized.index(name))
    if dataset in PRICE_DATASETS and not header_present:
        candidates.insert(0, 0)
    if dataset == "metrics" and not header_present:
        candidates.insert(0, 0)
    for candidate in candidates:
        values = [row[candidate] for row in body if len(row) > candidate]
        if sum(_time_to_ms(value) is not None for value in values[:100]) >= 2:
            return (columns[candidate] if columns and candidate < len(columns) else f"column_{candidate}"), values
    # Funding archives are not formally documented in the repository README.
    # Only infer a temporal field when sample values actually parse as timestamps.
    if not header_present and dataset == "fundingRate":
        width = max((len(row) for row in body), default=0)
        for candidate in range(width):
            values = [row[candidate] for row in body if len(row) > candidate]
            if sum(_time_to_ms(value) is not None for value in values[:100]) >= 2:
                return f"column_{candidate}", values
    return None, []

def inspect_csv_sample(
    zip_bytes: bytes, dataset: str
) -> dict[str, Any]:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        members = [
            name for name in archive.namelist()
            if not name.endswith("/") and name.lower().endswith((".csv", ".txt"))
        ]
        if not members:
            return {
                "inspection_status": "NO_CSV_MEMBER",
                "member_names": archive.namelist()[:20],
            }
        member = members[0]
        payload = archive.read(member)
    text = payload[:2_000_000].decode("utf-8-sig", errors="replace")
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
            "member_name": member,
            "columns": None,
            "column_count": 0,
            "sample_rows": 0,
        }
    header_present = detect_header(rows[0])
    data_rows = rows[1:] if header_present else rows
    field_count = max((len(row) for row in data_rows), default=len(rows[0]))
    if header_present:
        columns: list[str] | None = [cell.strip() for cell in rows[0]]
        columns_source = "observed_csv_header"
    else:
        columns, columns_source = columns_for_dataset(dataset, field_count)
        if columns is None:
            columns = [f"column_{index}" for index in range(field_count)]
            columns_source = "positional_unknown"
    time_column, timestamp_values = _sample_timestamp_column(
        rows, columns, header_present, dataset
    )
    resolution_ms = infer_resolution_ms(timestamp_values)
    return {
        "inspection_status": "OK",
        "member_name": member,
        "header_present": header_present,
        "columns": columns,
        "columns_source": columns_source,
        "column_count": field_count,
        "sample_rows": len(data_rows),
        "sample_truncated": len(data_rows) >= MAX_SAMPLE_ROWS,
        "timestamp_column": time_column,
        "median_observed_interval_ms": resolution_ms,
        "median_observed_interval_seconds": (
            round(resolution_ms / 1000, 3) if resolution_ms is not None else None
        ),
    }

def extract_checksum(checksum_text: str, archive_filename: str) -> str | None:
    matches = re.findall(r"\b([0-9a-fA-F]{64})\b", checksum_text)
    if not matches:
        return None
    # Prefer a checksum line explicitly naming the selected ZIP.
    for line in checksum_text.splitlines():
        if archive_filename in line:
            match = re.search(r"\b([0-9a-fA-F]{64})\b", line)
            if match:
                return match.group(1).lower()
    return matches[0].lower()

class OfficialHostRedirectHandler(HTTPRedirectHandler):
    """Refuse redirects away from the official public data hostname."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urljoin(req.full_url, newurl)
        if urlparse(target).hostname != "data.binance.vision":
            raise HTTPError(req.full_url, code, "redirect outside data.binance.vision refused", headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, target)

HTTP_OPENER = build_opener(OfficialHostRedirectHandler())

def fetch_limited(url: str, max_bytes: int) -> tuple[bytes | None, dict[str, Any]]:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != "data.binance.vision":
        return None, {"http_status": None, "error": "NON_OFFICIAL_HOST_REFUSED"}
    request = Request(url, headers={"User-Agent": USER_AGENT}, method="GET")
    try:
        with HTTP_OPENER.open(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
            data = response.read(max_bytes + 1)
            if len(data) > max_bytes:
                return None, {
                    "http_status": response.status,
                    "error": "SIZE_LIMIT_EXCEEDED",
                    "max_bytes": max_bytes,
                }
            return data, {"http_status": response.status, "bytes": len(data), "error": None}
    except HTTPError as exc:
        return None, {"http_status": exc.code, "error": f"HTTP_{exc.code}"}
    except (URLError, TimeoutError, OSError) as exc:
        return None, {"http_status": None, "error": f"{type(exc).__name__}: {exc}"[:500]}

def verify_one_archive(object_key: str, dataset: str) -> dict[str, Any]:
    filename = PurePosixPath(object_key).name
    checksum_url = BASE_URL + quote(object_key + ".CHECKSUM", safe="/-_.")
    archive_url = BASE_URL + quote(object_key, safe="/-_.")
    checksum_bytes, checksum_meta = fetch_limited(checksum_url, MAX_CHECKSUM_BYTES)
    result: dict[str, Any] = {
        "object_key": object_key,
        "checksum_url": checksum_url,
        "archive_url": archive_url,
        "checksum_sidecar_http_status": checksum_meta.get("http_status"),
        "archive_http_status": None,
        "verification_status": "NOT_VERIFIED",
        "expected_sha256": None,
        "observed_sha256": None,
        "archive_size_bytes": None,
        "error": checksum_meta.get("error"),
    }
    if checksum_bytes is None:
        return result
    expected = extract_checksum(checksum_bytes.decode("utf-8", errors="replace"), filename)
    result["expected_sha256"] = expected
    if expected is None:
        result["error"] = "CHECKSUM_SIDECAR_HAS_NO_SHA256"
        return result
    archive_bytes, archive_meta = fetch_limited(archive_url, MAX_ARCHIVE_BYTES)
    result["archive_http_status"] = archive_meta.get("http_status")
    result["archive_size_bytes"] = archive_meta.get("bytes")
    if archive_bytes is None:
        result["error"] = archive_meta.get("error")
        return result
    observed = hashlib.sha256(archive_bytes).hexdigest()
    result["observed_sha256"] = observed
    result["verification_status"] = "VERIFIED" if observed == expected else "MISMATCH"
    if observed != expected:
        result["error"] = "SHA256_MISMATCH"
        return result
    try:
        result["sample_inspection"] = inspect_csv_sample(archive_bytes, dataset)
    except (zipfile.BadZipFile, OSError, csv.Error) as exc:
        result["sample_inspection"] = {"inspection_status": "INSPECTION_ERROR"}
        result["error"] = f"{type(exc).__name__}: {exc}"[:500]
    return result

def _find_listing_record(
    records: list[dict[str, Any]], symbol: str, dataset: str,
    interval: str | None = None, preferred_period: str = "daily"
) -> tuple[dict[str, Any] | None, str | None]:
    periods = [preferred_period, "monthly" if preferred_period == "daily" else "daily"]
    for period in periods:
        for record in records:
            if (
                record["symbol"] == symbol
                and record["dataset"] == dataset
                and record["period"] == period
                and record["interval"] == interval
                and record.get("files")
            ):
                return record, period
    return None, None

def build_checksum_targets(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # Exactly one representative archive per logical dataset. Kline families
    # are sampled at 1h; 1h/4h/1d prefixes are all inventoried separately.
    groups = [("metrics", None), ("fundingRate", None)]
    groups.extend((dataset, "1h") for dataset in PRICE_DATASETS)
    targets = []
    for dataset, sample_interval in groups:
        selected = None
        selected_period = None
        selected_symbol = None
        for symbol_info in SAMPLE_SYMBOLS:
            record, period = _find_listing_record(
                records, symbol_info["symbol"], dataset, sample_interval, "daily"
            )
            if record is not None:
                selected = record
                selected_period = period
                selected_symbol = symbol_info["symbol"]
                break
        if selected is None:
            targets.append({
                "dataset": dataset,
                "sample_interval": sample_interval,
                "verification_status": "NO_REPRESENTATIVE_ZIP_LISTED",
            })
            continue
        filename = sorted(selected["files"])[-1]
        object_key = selected["prefix"] + filename
        verification = verify_one_archive(object_key, dataset)
        targets.append({
            "dataset": dataset,
            "sample_interval": sample_interval,
            "symbol": selected_symbol,
            "period": selected_period,
            "sample_file": filename,
            **verification,
        })
        time.sleep(1.0)
    return targets

def build_logical_dataset_summaries(
    records: list[dict[str, Any]], checksums: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    summaries: list[dict[str, Any]] = []
    for checksum in checksums:
        dataset = checksum.get("dataset", "")
        sample_interval = checksum.get("sample_interval")
        listings = [
            {
                "symbol": record["symbol"],
                "period": record["period"],
                "interval": record["interval"],
                "prefix": record["prefix"],
                "listing_status": record["listing_status"],
                "http_status": record["http_status"],
                "files_count": record["files_count"],
                "first_file": record["first_file"],
                "last_file": record["last_file"],
                "first_file_observed": record["first_file_observed"],
                "last_file_observed": record["last_file_observed"],
                "listing_complete": record["listing_complete"],
                "pages": record["pages"],
            }
            for record in records
            if record["dataset"] == dataset
        ]
        inspection = checksum.get("sample_inspection", {})
        summaries.append({
            "dataset": dataset,
            "sample_interval": sample_interval,
            "listings_by_symbol_period_and_interval": listings,
            "sample_symbol": checksum.get("symbol"),
            "sample_period": checksum.get("period"),
            "sample_file": checksum.get("sample_file"),
            "columns": inspection.get("columns"),
            "column_count": inspection.get("column_count"),
            "columns_source": inspection.get("columns_source"),
            "timestamp_column": inspection.get("timestamp_column"),
            "median_observed_interval_ms": inspection.get("median_observed_interval_ms"),
            "median_observed_interval_seconds": inspection.get("median_observed_interval_seconds"),
            "checksum_verification_status": checksum.get("verification_status"),
            "expected_sha256": checksum.get("expected_sha256"),
            "observed_sha256": checksum.get("observed_sha256"),
            "archive_size_bytes": checksum.get("archive_size_bytes"),
            "checksum_error": checksum.get("error"),
        })
    return summaries


def run_inventory() -> dict[str, Any]:
    started = utc_now()
    records: list[dict[str, Any]] = []
    errors: list[str] = []
    pages_used = 0
    budget_exhausted = False
    inventory_clock_started = time.monotonic()
    from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_default_navigation_timeout(NAVIGATION_TIMEOUT_MS)
        for spec in build_prefix_specs():
            record = {
                **spec,
                "listing_status": "NOT_STARTED",
                "http_status": None,
                "pages": 0,
                "files_count": 0,
                "first_file": None,
                "last_file": None,
                "first_file_observed": None,
                "last_file_observed": None,
                "listing_complete": False,
                "files": [],
                "error": None,
            }
            if pages_used >= MAX_TOTAL_PAGES:
                record["listing_status"] = "GLOBAL_PAGE_BUDGET_EXHAUSTED"
                record["error"] = "MAX_TOTAL_PAGES reached"
                budget_exhausted = True
                records.append(record)
                continue
            current_url = listing_url(spec["prefix"])
            seen_urls: set[str] = set()
            collected: set[str] = set()
            complete = False
            try:
                for page_number in range(MAX_PAGES_PER_PREFIX):
                    if (
                        pages_used >= MAX_TOTAL_PAGES
                        or time.monotonic() - inventory_clock_started >= MAX_TOTAL_RUNTIME_SECONDS
                    ):
                        budget_exhausted = True
                        break
                    if current_url in seen_urls:
                        break
                    seen_urls.add(current_url)
                    if pages_used:
                        time.sleep(LIST_DELAY_SECONDS)
                    response = page.goto(current_url, wait_until="domcontentloaded")
                    # The public UI hydrates its object table asynchronously.
                    page.wait_for_timeout(LISTING_RENDER_WAIT_MS)
                    pages_used += 1
                    record["pages"] += 1
                    if response is not None:
                        record["http_status"] = response.status
                        if response.status >= 400:
                            record["listing_status"] = f"HTTP_{response.status}"
                            break
                    anchors = page.locator("a").evaluate_all(
                        "(els) => els.map(a => ({text:(a.innerText || a.textContent || '').trim(), href:a.getAttribute('href'), rel:a.getAttribute('rel'), title:a.getAttribute('title')}))"
                    )
                    found, next_url = extract_listing_links(anchors, page.url)
                    collected.update(found)
                    if not next_url:
                        complete = True
                        break
                    current_url = next_url
                record["files"] = sorted(collected)
                record["files_count"] = len(collected)
                record["first_file_observed"] = min(collected) if collected else None
                record["last_file_observed"] = max(collected) if collected else None
                record["listing_complete"] = complete
                record["first_file"] = min(collected) if collected and complete else None
                record["last_file"] = max(collected) if collected and complete else None
                if record["listing_status"].startswith("HTTP_"):
                    pass
                elif collected:
                    record["listing_status"] = "LISTED" if complete else "LISTED_PARTIAL"
                else:
                    record["listing_status"] = (
                        "NO_OBJECT_LINKS_OR_LAYOUT_UNRECOGNIZED"
                        if complete else "LISTING_INCOMPLETE_NO_OBJECT_LINKS"
                    )
            except PlaywrightTimeoutError as exc:
                record["listing_status"] = "TIMEOUT"
                record["error"] = str(exc)[:500]
            except Exception as exc:  # Inventory must preserve a partial JSON on website changes.
                record["listing_status"] = "LISTING_ERROR"
                record["error"] = f"{type(exc).__name__}: {exc}"[:500]
                errors.append(record["error"])
            records.append(record)
        browser.close()

    checksums = build_checksum_targets(records)
    completed = utc_now()
    incomplete_listings = sum(not item["listing_complete"] for item in records)
    unresolved_statuses = {
        "NO_OBJECT_LINKS_OR_LAYOUT_UNRECOGNIZED",
        "LISTING_INCOMPLETE_NO_OBJECT_LINKS",
        "TIMEOUT",
        "LISTING_ERROR",
        "GLOBAL_PAGE_BUDGET_EXHAUSTED",
    }
    unresolved_listings = sum(
        item["listing_status"] in unresolved_statuses
        or item["listing_status"].startswith("HTTP_")
        for item in records
    )
    checksum_failures = sum(
        item.get("verification_status") not in {"VERIFIED", "NO_REPRESENTATIVE_ZIP_LISTED"}
        for item in checksums
    )
    logical_datasets = build_logical_dataset_summaries(records, checksums)
    status = (
        "COMPLETE"
        if incomplete_listings == 0
        and unresolved_listings == 0
        and checksum_failures == 0
        and not budget_exhausted
        else "PARTIAL"
    )
    return {
        "schema_version": 1,
        "inventory_type": "metadata_only_usdm_public_archive_inventory",
        "status": status,
        "started_at_utc": started,
        "finished_at_utc": completed,
        "source": BASE_URL,
        "listing_method": "official data.binance.vision web UI query parameter prefix",
        "unsupported_access_methods_not_used": [
            "regional S3 bucket/listing endpoints",
            "fapi.binance.com",
            "proxy or VPN routing",
        ],
        "safety_limits": {
            "secrets_used": False,
            "credentials_used": False,
            "concurrent_listing_requests": 1,
            "minimum_delay_seconds_between_listing_pages": LIST_DELAY_SECONDS,
            "max_pages_per_prefix": MAX_PAGES_PER_PREFIX,
            "max_total_pages": MAX_TOTAL_PAGES,
            "max_listing_runtime_seconds": MAX_TOTAL_RUNTIME_SECONDS,
            "per_request_timeout_seconds": HTTP_TIMEOUT_SECONDS,
            "listing_render_wait_ms": LISTING_RENDER_WAIT_MS,
            "max_archive_download_bytes": MAX_ARCHIVE_BYTES,
            "max_checksum_download_bytes": MAX_CHECKSUM_BYTES,
            "historical_bulk_download": False,
            "logical_dataset_count": 6,
            "representative_checksum_checks_per_logical_dataset": 1,
        },
        "sample_symbols": SAMPLE_SYMBOLS,
        "prefix_count": len(records),
        "listing_pages_used": pages_used,
        "global_page_budget_exhausted": budget_exhausted,
        "incomplete_listing_count": incomplete_listings,
        "unresolved_listing_count": unresolved_listings,
        "checksum_sample_count": len(checksums),
        "checksum_verification_failures": checksum_failures,
        "datasets": logical_datasets,
        "prefixes": [
            {key: value for key, value in record.items() if key != "files"}
            for record in records
        ],
        "checksum_samples": checksums,
        "errors": errors,
        "interpretation_notes": [
            "A listing parser/layout failure is not evidence that a dataset does not exist.",
            "Observed first/last file names and counts are exact only when listing_complete is true.",
            "Exactly one representative ZIP is downloaded per logical dataset family; klines families use the 1h sample.",
            "LITUSDT is a reused ticker; directory contents alone do not distinguish its old and new contract incarnations.",
            "Top-trader fields may be present in daily metrics files but are excluded from project analysis.",
            "Metrics create_time semantics must be checked per file; issues #491 and #558 report changes/re-publications.",
        ],
    }

def main() -> int:
    report: dict[str, Any]
    try:
        report = run_inventory()
    except Exception as exc:
        report = {
            "schema_version": 1,
            "inventory_type": "metadata_only_usdm_public_archive_inventory",
            "status": "ERROR",
            "started_at_utc": utc_now(),
            "finished_at_utc": utc_now(),
            "source": BASE_URL,
            "errors": [f"{type(exc).__name__}: {exc}"[:1000]],
            "safety_limits": {
                "secrets_used": False,
                "credentials_used": False,
                "historical_bulk_download": False,
            },
        }
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(json.dumps({
        "status": report.get("status"),
        "prefix_count": report.get("prefix_count"),
        "listing_pages_used": report.get("listing_pages_used"),
        "checksum_sample_count": report.get("checksum_sample_count"),
        "artifact_file": str(OUTPUT_PATH),
    }, indent=2))
    # The workflow's success means the inventory report was emitted. Its JSON
    # status carries COMPLETE/PARTIAL/ERROR and must be reviewed separately.
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
