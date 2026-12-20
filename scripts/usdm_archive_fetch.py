"""Bounded, resumable USD-M archive transport and offline pilot runner.

The module is intentionally isolated from Spot and the trading engine. Importing
it performs no I/O. Network access occurs only when the CLI is explicitly run;
tests inject a simulated transport.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import math
import json
import os
import re
import socket
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Mapping, Protocol, Sequence

from usdm_archive_core import (
    ALLOWED_SYMBOLS,
    PRICE_DATASETS,
    METRICS_COLUMNS,
    ArchiveError,
    ParsedCSV,
    SchemaMismatch,
    aggregate_ohlcv_1h,
    archive_key,
    deduplicate_metrics,
    normalize_timestamp,
    metrics_column_profile,
    parse_checksum,
    parse_csv,
    verify_sha256,
)

BASE_URL = "https://data.binance.vision"
ALLOWED_HOST = "data.binance.vision"
USER_AGENT = (
    "QuantLabBinance-USDM-ArchivePilot/1.0 "
    "(read-only research; https://github.com/AegisTensor/btc-sol-quant-data)"
)
MAX_REQUESTS_HARD_CAP = 4_500
MAX_DEADLINE_HARD_CAP_SECONDS = 90 * 60
MAX_TIMEOUT_HARD_CAP_SECONDS = 10
MAX_ZIP_HARD_CAP_BYTES = 20 * 1024 * 1024
DEFAULT_MAX_CSV_BYTES = 64 * 1024 * 1024
CHECKSUM_MAX_BYTES = 64 * 1024
FORENSIC_CSV_PREVIEW_MAX_BYTES = 1024 * 1024
CHECKPOINT_FILENAME = "usdm_archive_checkpoint.json"
REPORT_FILENAME = "usdm_archive_pilot_report.json"
MANIFEST_FILENAME = "usdm_archive_manifest.json"
PRICE_FAMILIES = ("klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines")

# Earliest USD-M symbol availability dates used to adjudicate pre-listing 404s.
# Binance notices: BTC 2019-09-09; ETH 2019-11-29; XRP 2020-01-06.
# Independent USD-M market-history sources identify SOLUSDT from 2020-09-14.
SYMBOL_CONTRACT_START_INFO = {
    "BTCUSDT": {
        "date": date(2019, 9, 9),
        "source_name": "Binance Blog — Making a Difference in the Derivatives Landscape",
        "source_url": "https://www.binance.com/en/blog/all/421499824684900979",
        "source_type": "official_binance",
        "official": True,
    },
    "ETHUSDT": {
        "date": date(2019, 11, 29),
        "source_name": "Binance Support — ETH/USDT Perpetual Contract Launch",
        "source_url": "https://www.binance.com/en/support/announcement/detail/360036964392",
        "source_type": "official_binance",
        "official": True,
    },
    "XRPUSDT": {
        "date": date(2020, 1, 6),
        "source_name": "Binance Support — XRP/USDT Perpetual Contract Launch",
        "source_url": "https://www.binance.com/en/support/announcement/detail/360038497311",
        "source_type": "official_binance",
        "official": True,
    },
    "SOLUSDT": {
        "date": date(2020, 9, 14),
        "source_name": "Edgetrail — SOLUSDT perpetual history start date",
        "source_url": "https://edgetrail.app/replay/solusdt/",
        "source_type": "non_official_market_history",
        "official": False,
    },
}
ABSENCE_POLICY = (
    "Every HTTP 404 on a .CHECKSUM sidecar is non-blocking. If the complete "
    "archive period ends before the informational contract launch date, status "
    "is ABSENT_CONFIRMED; otherwise it is "
    "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE. A ZIP HTTP 404 after a successful "
    "checksum response is ABSENCE_INCONSISTENT and blocks the pilot. Contract "
    "launch dates are informational only and do not imply dataset availability."
)


class FetchError(RuntimeError):
    """Base class for controlled archive-fetch failures."""


class SecurityError(FetchError):
    """A URL, redirect, or output path violates an allowlist."""


class BudgetExceeded(FetchError):
    """Request or total-runtime budget was exhausted."""


class RetryableStop(FetchError):
    """A transient host/network response stopped the current execution."""


class HostStop(FetchError):
    """The host or operator instructed the fetcher to stop."""


class TransportFailure(FetchError):
    """A non-HTTP transport error occurred."""


class PayloadTooLarge(FetchError):
    """A response exceeded its configured byte cap; payload holds received bytes."""

    def __init__(self, message: str, payload: bytes | None = None) -> None:
        self.payload = payload
        super().__init__(message)


class PlanError(FetchError):
    """The pilot plan or a checkpoint is invalid."""


class Transport(Protocol):
    def get(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        timeout: float,
        max_bytes: int,
    ) -> "HTTPResponse":
        """Perform one GET and return redirects without following them."""


@dataclass(frozen=True)
class HTTPResponse:
    status: int
    headers: Mapping[str, str]
    body: bytes


@dataclass(frozen=True)
class FetchLimits:
    max_requests: int = MAX_REQUESTS_HARD_CAP
    deadline_seconds: float = MAX_DEADLINE_HARD_CAP_SECONDS
    request_interval_seconds: float = 1.0
    timeout_seconds: float = MAX_TIMEOUT_HARD_CAP_SECONDS
    max_zip_bytes: int = MAX_ZIP_HARD_CAP_BYTES
    max_csv_bytes: int = DEFAULT_MAX_CSV_BYTES
    max_redirects: int = 5
    backoff_base_seconds: float = 60.0
    backoff_max_seconds: float = 3_600.0
    reference_tolerance_pct: float = 1.0
    archive_anomaly_threshold_pct: float = 2.0
    reference_large_deviation_threshold_pct: float = 10.0

    def __post_init__(self) -> None:
        if not 1 <= self.max_requests <= MAX_REQUESTS_HARD_CAP:
            raise ValueError(f"max_requests must be between 1 and {MAX_REQUESTS_HARD_CAP}")
        if not 1 <= self.deadline_seconds <= MAX_DEADLINE_HARD_CAP_SECONDS:
            raise ValueError(
                f"deadline_seconds must be between 1 and {MAX_DEADLINE_HARD_CAP_SECONDS}"
            )
        if self.request_interval_seconds < 1.0:
            raise ValueError("request_interval_seconds cannot be below 1 second")
        if not 0 < self.timeout_seconds <= MAX_TIMEOUT_HARD_CAP_SECONDS:
            raise ValueError(f"timeout_seconds cannot exceed {MAX_TIMEOUT_HARD_CAP_SECONDS}")
        if not 1 <= self.max_zip_bytes <= MAX_ZIP_HARD_CAP_BYTES:
            raise ValueError(f"max_zip_bytes cannot exceed {MAX_ZIP_HARD_CAP_BYTES}")
        if not 1 <= self.max_csv_bytes <= 256 * 1024 * 1024:
            raise ValueError("max_csv_bytes must be in 1..256 MiB")
        if not 0 <= self.max_redirects <= 5:
            raise ValueError("max_redirects must be in 0..5")
        if self.backoff_base_seconds < 1 or self.backoff_max_seconds < self.backoff_base_seconds:
            raise ValueError("retry backoff must be positive and increasing")
        if (not math.isfinite(self.reference_tolerance_pct)
                or not 0 <= self.reference_tolerance_pct <= 100):
            raise ValueError("reference_tolerance_pct must be finite and in 0..100")
        if (not math.isfinite(self.archive_anomaly_threshold_pct)
                or not 0 <= self.archive_anomaly_threshold_pct <= 100):
            raise ValueError("archive_anomaly_threshold_pct must be finite and in 0..100")
        if self.archive_anomaly_threshold_pct <= self.reference_tolerance_pct:
            raise ValueError(
                "archive_anomaly_threshold_pct must be greater than reference_tolerance_pct"
            )
        if (not math.isfinite(self.reference_large_deviation_threshold_pct)
                or not 0 <= self.reference_large_deviation_threshold_pct <= 100):
            raise ValueError(
                "reference_large_deviation_threshold_pct must be finite and in 0..100"
            )
        if self.reference_large_deviation_threshold_pct <= self.reference_tolerance_pct:
            raise ValueError(
                "reference_large_deviation_threshold_pct must be greater than reference_tolerance_pct"
            )


@dataclass(frozen=True)
class ObjectSpec:
    symbol: str
    dataset: str
    period: str
    when: date
    interval: str | None = None
    role: str = "source"

    @property
    def key(self) -> str:
        return archive_key(
            self.symbol, self.dataset, self.period, self.when, self.interval
        )

    @property
    def filename(self) -> str:
        return PurePosixPath(self.key).name

    @property
    def url(self) -> str:
        return f"{BASE_URL}/{self.key}"

    @property
    def checksum_url(self) -> str:
        return f"{self.url}.CHECKSUM"

    def as_json(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "dataset": self.dataset,
            "period": self.period,
            "when": self.when.isoformat(),
            "interval": self.interval,
            "role": self.role,
            "key": self.key,
            "url": self.url,
            "checksum_url": self.checksum_url,
        }


def is_allowed_archive_url(url: str) -> bool:
    """Only HTTPS URLs on the exact official archive host and port are valid."""
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme.lower() == "https"
        and (parsed.hostname or "").lower() == ALLOWED_HOST
        and port in (None, 443)
        and parsed.username is None
        and parsed.password is None
        and bool(parsed.path)
        and not parsed.fragment
    )


def previous_complete_month(as_of: date | None = None) -> date:
    day = as_of or datetime.now(timezone.utc).date()
    first_of_current = date(day.year, day.month, 1)
    last_previous = first_of_current - timedelta(days=1)
    return date(last_previous.year, last_previous.month, 1)


def build_pilot_plan(
    month: date | None = None,
    *,
    symbol: str = "BTCUSDT",
    as_of: date | None = None,
) -> tuple[ObjectSpec, ...]:
    """Build the deterministic 16-object single-symbol pilot for one closed month."""
    if symbol not in ALLOWED_SYMBOLS:
        raise ValueError(f"unsupported USD-M symbol: {symbol}")
    selected = month or previous_complete_month(as_of)
    selected = date(selected.year, selected.month, 1)
    current_month = date((as_of or datetime.now(timezone.utc).date()).year,
                         (as_of or datetime.now(timezone.utc).date()).month, 1)
    if selected >= current_month:
        raise ValueError("pilot month must be a fully closed UTC calendar month")

    plan: list[ObjectSpec] = []
    for dataset in PRICE_FAMILIES:
        plan.append(ObjectSpec(symbol, dataset, "monthly", selected, "1h", "primary_1h"))
    plan.append(ObjectSpec(symbol, "fundingRate", "monthly", selected, None, "funding"))
    for day in range(1, 4):
        plan.append(ObjectSpec(
            symbol, "metrics", "daily", date(selected.year, selected.month, day),
            None, "metrics_5m",
        ))
    for dataset in PRICE_FAMILIES:
        for interval in ("4h", "1d"):
            plan.append(ObjectSpec(
                symbol, dataset, "monthly", selected, interval, f"direct_validation_{interval}"
            ))
    return tuple(plan)



def _archive_period_end_date(spec: ObjectSpec) -> date:
    if spec.period == "daily":
        return spec.when
    next_month = (
        date(spec.when.year + 1, 1, 1)
        if spec.when.month == 12
        else date(spec.when.year, spec.when.month + 1, 1)
    )
    return next_month - timedelta(days=1)


def _absence_record(
    spec: ObjectSpec,
    *,
    source: str,
    checksum_expected_sha256: str | None = None,
) -> dict[str, Any]:
    """Classify an archive 404; checksum-sidecar absence never blocks progress."""
    if source not in {"checksum", "zip"}:
        raise ValueError("absence source must be checksum or zip")
    launch_info = SYMBOL_CONTRACT_START_INFO[spec.symbol]
    launch_date = launch_info["date"]
    period_end = _archive_period_end_date(spec)
    predates_launch = period_end < launch_date

    if source == "checksum":
        status = (
            "ABSENT_CONFIRMED"
            if predates_launch
            else "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE"
        )
        reason = (
            "ARCHIVE_PERIOD_PRECEDES_CONTRACT_LAUNCH"
            if predates_launch
            else "CHECKSUM_404_DATASET_NOT_YET_PUBLISHED_OR_UNAVAILABLE"
        )
        blocking = False
    else:
        # A present checksum sidecar followed by a missing ZIP is inconsistent.
        status = "ABSENCE_INCONSISTENT"
        reason = "ZIP_OBJECT_404_WITH_CHECKSUM"
        blocking = True

    record: dict[str, Any] = {
        "status": status,
        "reason": reason,
        "http_status": 404,
        "absence_source": source,
        "absence_expected_by_launch_date": predates_launch,
        "absence_blocks_pilot": blocking,
        "contract_launch_date": launch_date.isoformat(),
        "contract_launch_date_source": launch_info["source_name"],
        "contract_launch_date_source_url": launch_info["source_url"],
        "contract_launch_date_source_type": launch_info["source_type"],
        "contract_launch_date_source_official": launch_info["official"],
        "archive_period_end_date": period_end.isoformat(),
        "absence_policy": ABSENCE_POLICY,
        "symbol": spec.symbol,
        "dataset": spec.dataset,
        "interval": spec.interval,
        "period_start": spec.when.isoformat(),
        "object_key": spec.key,
    }
    if checksum_expected_sha256 is not None:
        record["checksum_expected_sha256"] = checksum_expected_sha256
    return record

def _build_symbol_summary(
    plan: Sequence[ObjectSpec],
    objects: Sequence[Mapping[str, Any] | None],
    symbol: str,
) -> dict[str, Any]:
    metrics_profiles: list[dict[str, Any]] = []
    grouped: dict[str, list[dict[str, Any]]] = {
        family: [] for family in (*PRICE_FAMILIES, "fundingRate", "metrics")
    }
    for spec, raw_record in zip(plan, objects):
        record = raw_record if isinstance(raw_record, Mapping) else {}
        status = str(record.get("status") or "NOT_ATTEMPTED")
        item: dict[str, Any] = {
            "role": spec.role,
            "period_start": spec.when.isoformat(),
            "interval": spec.interval,
            "status": status,
        }
        if "absence_expected_by_launch_date" in record:
            item["absence_expected_by_launch_date"] = record[
                "absence_expected_by_launch_date"
            ]
        grouped[spec.dataset].append(item)

        if spec.dataset == "metrics":
            metrics_profiles.append({
                "period_start": spec.when.isoformat(),
                "status": status,
                "row_count": record.get(
                    "column_profile_row_count", record.get("row_count")
                ),
                "column_fill_counts": record.get("column_fill_counts", {}),
                "column_status": record.get("column_status", {}),
                "column_availability": record.get("column_availability", {}),
            })

    families: dict[str, Any] = {}
    absence_statuses = {
        "ABSENT_CONFIRMED",
        "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE",
    }
    for family, items in grouped.items():
        counts: dict[str, int] = {}
        for item in items:
            counts[item["status"]] = counts.get(item["status"], 0) + 1
        verified = counts.get("VERIFIED", 0)
        absent = sum(counts.get(status, 0) for status in absence_statuses)
        if items and verified == len(items):
            availability = "PRESENT"
        elif verified and absent:
            availability = "PARTIAL"
        elif items and counts.get("ABSENT_CONFIRMED", 0) == len(items):
            availability = "ABSENT_CONFIRMED"
        elif items and absent == len(items):
            availability = "ABSENT_OR_UNAVAILABLE"
        elif verified:
            availability = "PARTIAL"
        elif items:
            availability = "UNRESOLVED"
        else:
            availability = "NO_OBJECTS_PLANNED"
        families[family] = {
            "availability": availability,
            "exists": verified > 0,
            "planned_objects": len(items),
            "verified_objects": verified,
            "absent_objects": absent,
            "status_counts": counts,
            "objects": items,
        }

    launch_info = SYMBOL_CONTRACT_START_INFO[symbol]
    return {
        "symbol": symbol,
        "contract_launch_date": launch_info["date"].isoformat(),
        "contract_launch_date_source": launch_info["source_name"],
        "contract_launch_date_source_url": launch_info["source_url"],
        "contract_launch_date_source_type": launch_info["source_type"],
        "contract_launch_date_source_official": launch_info["official"],
        "metrics_column_profiles": metrics_profiles,
        "families": families,
    }

def pilot_budget_estimate(
    plan: Sequence[ObjectSpec],
    limits: FetchLimits,
) -> dict[str, int | float]:
    """Estimate base and worst-case redirect requests before any network I/O."""
    object_count = len(plan)
    base_requests = object_count * 2  # one checksum GET and one ZIP GET per object
    worst_case_requests = base_requests * (limits.max_redirects + 1)
    worst_case_seconds = worst_case_requests * max(
        limits.timeout_seconds, limits.request_interval_seconds
    )
    estimate: dict[str, int | float] = {
        "object_count": object_count,
        "checksum_and_zip_requests_without_redirects": base_requests,
        "worst_case_requests_including_redirects": worst_case_requests,
        "worst_case_sequential_seconds": worst_case_seconds,
        "configured_max_requests": limits.max_requests,
        "configured_deadline_seconds": limits.deadline_seconds,
    }
    if worst_case_requests > limits.max_requests:
        raise BudgetExceeded(
            f"pilot worst-case budget {worst_case_requests} exceeds "
            f"configured max_requests={limits.max_requests}"
        )
    if worst_case_seconds > limits.deadline_seconds:
        raise BudgetExceeded(
            f"pilot worst-case duration {worst_case_seconds}s exceeds "
            f"configured deadline={limits.deadline_seconds}s"
        )
    return estimate


class RequestBudget:
    """Sequential rate/budget gate shared by all requests and redirect hops."""

    def __init__(
        self,
        limits: FetchLimits,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.limits = limits
        self.clock = clock
        self.sleeper = sleeper
        self.started_at = clock()
        self.last_started_at: float | None = None
        self.request_count = 0
        self._lock = threading.Lock()

    def assert_time_left(self) -> None:
        if self.clock() - self.started_at >= self.limits.deadline_seconds:
            raise BudgetExceeded("MAX_TOTAL_RUNTIME_REACHED")

    def acquire(self) -> None:
        with self._lock:
            if self.request_count >= self.limits.max_requests:
                raise BudgetExceeded("MAX_REQUESTS_REACHED")
            self.assert_time_left()
            if self.last_started_at is not None:
                elapsed = self.clock() - self.last_started_at
                pause = self.limits.request_interval_seconds - elapsed
                if pause > 0:
                    self.sleeper(pause)
            self.assert_time_left()
            self.last_started_at = self.clock()
            self.request_count += 1


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        return None


class UrllibTransport:
    """Default stdlib transport with environment proxies explicitly disabled."""

    def __init__(self) -> None:
        # Supplying an empty ProxyHandler explicitly suppresses urllib's
        # environment-derived default proxy handler.
        self._proxy_handler = urllib.request.ProxyHandler({})
        self._opener = urllib.request.build_opener(
            self._proxy_handler,
            _NoRedirectHandler(),
        )

    @staticmethod
    def _read_limited(stream: Any, max_bytes: int) -> bytes:
        data = stream.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise PayloadTooLarge(
                f"HTTP response exceeds {max_bytes} bytes", payload=data
            )
        return data

    def get(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        timeout: float,
        max_bytes: int,
    ) -> HTTPResponse:
        if not is_allowed_archive_url(url):
            raise SecurityError(f"refusing non-official URL: {url}")
        request = urllib.request.Request(url, headers=dict(headers), method="GET")
        try:
            with self._opener.open(request, timeout=timeout) as response:
                response_headers = dict(response.headers.items())
                content_length = response_headers.get("Content-Length")
                if content_length and int(content_length) > max_bytes:
                    try:
                        partial_body = self._read_limited(response, max_bytes)
                    except PayloadTooLarge as exc:
                        raise PayloadTooLarge(
                            f"Content-Length exceeds {max_bytes} bytes",
                            payload=exc.payload,
                        ) from exc
                    raise PayloadTooLarge(
                        f"Content-Length exceeds {max_bytes} bytes",
                        payload=partial_body,
                    )
                body = self._read_limited(response, max_bytes)
                return HTTPResponse(response.getcode(), response_headers, body)
        except urllib.error.HTTPError as exc:
            with exc:
                response_headers = dict(exc.headers.items()) if exc.headers else {}
                if 300 <= exc.code < 400:
                    body = b""
                else:
                    body = self._read_limited(exc, max_bytes)
                return HTTPResponse(exc.code, response_headers, body)
        except (socket.timeout, TimeoutError) as exc:
            raise RetryableStop(f"HTTP request timed out: {url}") from exc
        except urllib.error.URLError as exc:
            reason = exc.reason
            if isinstance(reason, (socket.timeout, TimeoutError)):
                raise RetryableStop(f"HTTP request timed out: {url}") from exc
            raise TransportFailure(f"HTTP transport failed: {reason}") from exc
        except OSError as exc:
            if isinstance(exc, (socket.timeout, TimeoutError)):
                raise RetryableStop(f"HTTP request timed out: {url}") from exc
            raise TransportFailure(f"HTTP transport failed: {exc}") from exc


class ArchiveHTTPClient:
    """Host-locked GET client; every redirect hop consumes budget and rate time."""

    REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})

    def __init__(
        self,
        transport: Transport,
        limits: FetchLimits,
        budget: RequestBudget,
        *,
        user_agent: str = USER_AGENT,
        stop_requested: Callable[[], bool] | None = None,
    ) -> None:
        if not user_agent or "QuantLabBinance" not in user_agent:
            raise ValueError("User-Agent must identify the QuantLabBinance research client")
        self.transport = transport
        self.limits = limits
        self.budget = budget
        self.user_agent = user_agent
        self.stop_requested = stop_requested
        self._request_lock = threading.Lock()

    def get(self, url: str, *, max_bytes: int) -> HTTPResponse:
        if not is_allowed_archive_url(url):
            raise SecurityError(f"refusing non-official URL: {url}")
        if max_bytes < 0:
            raise ValueError("max_bytes cannot be negative")

        with self._request_lock:
            current_url = url
            visited = {current_url}
            redirects = 0
            while True:
                if self.stop_requested is not None and self.stop_requested():
                    raise HostStop("operator/host stop instruction received")
                self.budget.acquire()
                response = self.transport.get(
                    current_url,
                    headers={
                        "User-Agent": self.user_agent,
                        "Accept-Encoding": "identity",
                        "Accept": "*/*",
                    },
                    timeout=self.limits.timeout_seconds,
                    max_bytes=max_bytes,
                )
                self.budget.assert_time_left()

                if response.status not in self.REDIRECT_CODES:
                    return response

                if redirects >= self.limits.max_redirects:
                    raise SecurityError("maximum redirect count exceeded")
                location = _header(response.headers, "Location")
                if not location:
                    raise TransportFailure("redirect response has no Location header")
                destination = urllib.parse.urljoin(current_url, location)
                if not is_allowed_archive_url(destination):
                    raise SecurityError(
                        f"redirect outside https://{ALLOWED_HOST} rejected"
                    )
                if destination in visited:
                    raise SecurityError("redirect loop detected")
                visited.add(destination)
                redirects += 1
                current_url = destination


def _header(headers: Mapping[str, str], name: str) -> str | None:
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return str(value)
    return None


class OutputStore:
    """Atomic output/checkpoint writer constrained to one resolved directory."""

    def __init__(self, output_dir: str | os.PathLike[str]) -> None:
        self.root = Path(output_dir).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.checkpoint_path = self.safe_path(CHECKPOINT_FILENAME)
        self.report_path = self.safe_path(REPORT_FILENAME)

    def safe_path(self, relative: str | os.PathLike[str]) -> Path:
        candidate = (self.root / Path(relative)).resolve()
        if candidate != self.root and self.root not in candidate.parents:
            raise SecurityError("output path escapes the selected output directory")
        return candidate

    def write_bytes(self, relative: str | os.PathLike[str], payload: bytes) -> str:
        destination = self.safe_path(relative)
        destination.parent.mkdir(parents=True, exist_ok=True)
        # Resolve again after mkdir to catch pre-existing symlinked parents.
        destination = self.safe_path(relative)
        temporary_name: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb", prefix=".usdm-tmp-", dir=destination.parent, delete=False
            ) as handle:
                temporary_name = handle.name
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, destination)
        finally:
            if temporary_name and os.path.exists(temporary_name):
                os.unlink(temporary_name)
        return str(destination.relative_to(self.root))

    def read_bytes(self, relative: str | os.PathLike[str], max_bytes: int) -> bytes:
        path = self.safe_path(relative)
        with path.open("rb") as handle:
            data = handle.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise PayloadTooLarge(f"cached file exceeds {max_bytes} bytes")
        return data

    def write_json(self, relative: str | os.PathLike[str], payload: Mapping[str, Any]) -> None:
        encoded = json.dumps(
            payload, indent=2, sort_keys=True, ensure_ascii=False, default=_json_default
        ).encode("utf-8") + b"\n"
        self.write_bytes(relative, encoded)

    def read_json(self, relative: str | os.PathLike[str]) -> dict[str, Any]:
        path = self.safe_path(relative)
        try:
            with path.open("r", encoding="utf-8") as handle:
                value = json.load(handle)
        except (OSError, json.JSONDecodeError) as exc:
            raise PlanError(f"cannot read checkpoint: {exc}") from exc
        if not isinstance(value, dict):
            raise PlanError("checkpoint root must be an object")
        return value


def _json_default(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def _plan_identity(
    plan: Sequence[ObjectSpec],
    symbol: str | None = None,
) -> str:
    selected_symbol = symbol or (plan[0].symbol if plan else None)
    canonical = json.dumps({
        "symbol": selected_symbol,
        "plan": [item.as_json() for item in plan],
    }, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _new_checkpoint(plan: Sequence[ObjectSpec], plan_id: str) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "symbol": plan[0].symbol,
        "plan_id_sha256": plan_id,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "plan": [item.as_json() for item in plan],
        "cursor": 0,
        "objects": [None for _ in plan],
        "status": "IN_PROGRESS",
        "stop_reason": None,
        "execution": {},
    }


def _timestamp_fields(parsed: ParsedCSV) -> tuple[int | None, int | None]:
    if not parsed.rows:
        return None, None
    if parsed.dataset in PRICE_DATASETS:
        field = "open_time"
    elif parsed.dataset == "metrics":
        field = "create_time"
    else:
        field = "calc_time"
    times = [normalize_timestamp(row[field], "ms") for row in parsed.rows]
    return min(times), max(times)


def _extract_single_csv(zip_payload: bytes, max_csv_bytes: int) -> tuple[str, bytes]:
    try:
        with zipfile.ZipFile(io.BytesIO(zip_payload), "r") as archive:
            members = archive.infolist()
            if len(members) != 1:
                raise SchemaMismatch(
                    f"ZIP must contain exactly one member; observed {len(members)}"
                )
            info = members[0]
            if info.is_dir() or not info.filename.lower().endswith(".csv"):
                raise SchemaMismatch("ZIP member must be exactly one CSV file")
            if info.file_size < 0 or info.file_size > max_csv_bytes:
                raise PayloadTooLarge(
                    f"uncompressed CSV exceeds configured {max_csv_bytes} bytes"
                )
            if info.flag_bits & 0x1:
                raise SchemaMismatch("encrypted ZIP members are not supported")
            chunks: list[bytes] = []
            total = 0
            with archive.open(info, "r") as member:
                while True:
                    chunk = member.read(min(64 * 1024, max_csv_bytes + 1 - total))
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_csv_bytes:
                        raise PayloadTooLarge(
                            f"uncompressed CSV exceeds configured {max_csv_bytes} bytes"
                        )
                    chunks.append(chunk)
            if total != info.file_size:
                raise SchemaMismatch("uncompressed member size differs from ZIP metadata")
            return info.filename, b"".join(chunks)
    except zipfile.BadZipFile as exc:
        raise SchemaMismatch(f"invalid ZIP archive: {exc}") from exc
    except FetchError:
        raise
    except (EOFError, OSError, RuntimeError) as exc:
        raise SchemaMismatch(f"cannot read ZIP member: {exc}") from exc


def _cache_relative_path(spec: ObjectSpec) -> str:
    return str(PurePosixPath("objects") / PurePosixPath(spec.key))


def _parse_verified_zip(
    spec: ObjectSpec,
    zip_payload: bytes,
    expected_sha256: str,
    limits: FetchLimits,
) -> tuple[dict[str, Any], ParsedCSV]:
    observed_sha = hashlib.sha256(zip_payload).hexdigest()
    if not verify_sha256(zip_payload, expected_sha256):
        raise _ChecksumMismatch(expected_sha256, observed_sha)
    member_name, csv_payload = _extract_single_csv(zip_payload, limits.max_csv_bytes)
    try:
        parsed = parse_csv(csv_payload, spec.dataset, symbol=spec.symbol)
    except (SchemaMismatch, ArchiveError, UnicodeDecodeError) as exc:
        raise _SchemaFailure(
            str(exc), original_class=type(exc).__name__
        ) from exc

    metrics_profile = (
        metrics_column_profile(parsed.rows) if spec.dataset == "metrics" else {}
    )
    exact_duplicates_collapsed = 0
    if spec.dataset == "metrics":
        deduplicated = deduplicate_metrics(parsed.rows)
        exact_duplicates_collapsed = int(deduplicated["exact_duplicates_collapsed"])
        if deduplicated["status"] == "BLOCKED":
            raise _DuplicateConflict(
                f"{len(deduplicated['quarantine'])} metrics rows quarantined"
            )
        parsed = ParsedCSV(
            parsed.dataset, parsed.columns, tuple(deduplicated["rows"]),
            parsed.header_present, parsed.symbol,
        )

    first_ms, last_ms = _timestamp_fields(parsed)
    record = {
        "status": "VERIFIED",
        "symbol": spec.symbol,
        "dataset": spec.dataset,
        "period": spec.period,
        "period_start": spec.when.isoformat(),
        "interval": spec.interval,
        "role": spec.role,
        "object_key": spec.key,
        "url": spec.url,
        "checksum_url": spec.checksum_url,
        "checksum_expected_sha256": expected_sha256,
        "source_zip_sha256": observed_sha,
        "zip_bytes": len(zip_payload),
        "csv_member": member_name,
        "csv_uncompressed_bytes": len(csv_payload),
        "columns": list(parsed.columns),
        "header_present": parsed.header_present,
        "row_count": len(parsed.rows),
        "exact_duplicates_collapsed": exact_duplicates_collapsed,
        "first_timestamp_ms": first_ms,
        "last_timestamp_ms": last_ms,
        "sample_rows_preview": [dict(row) for row in parsed.rows[:3]],
        "archive_path": None,
        **metrics_profile,
    }
    return record, parsed


class _ChecksumMismatch(FetchError):
    def __init__(self, expected: str, observed: str) -> None:
        self.expected = expected
        self.observed = observed
        super().__init__("ZIP SHA-256 does not match .CHECKSUM")


class _SchemaFailure(FetchError):
    def __init__(self, message: str, *, original_class: str | None = None) -> None:
        self.original_class = original_class
        super().__init__(message)


class _DuplicateConflict(FetchError):
    pass


def _empty_forensics() -> dict[str, Any]:
    return {
        "csv_member_name": None,
        "zip_member_count": None,
        "csv_member_count": None,
        "csv_uncompressed_bytes": None,
        "columns_detected": None,
        "header_detected": None,
        "header_preview": None,
        "first_rows_preview": [],
        "row_count_detected": None,
        "row_count_complete": False,
        "diagnostic_note": "CSV diagnostics unavailable",
    }


def _forensic_header_detected(first_row: Sequence[str], dataset: str) -> bool:
    if not first_row:
        return False
    first = first_row[0].strip()
    if dataset in PRICE_FAMILIES:
        try:
            from decimal import Decimal, InvalidOperation
            for cell in first_row:
                value = Decimal(cell.strip())
                if not value.is_finite():
                    return True
            return False
        except (InvalidOperation, ValueError):
            return True
    if dataset == "metrics":
        return first.lower() == "create_time" or bool(re.search(r"[A-Za-z]", first))
    if dataset == "fundingRate":
        return first.lower() == "calc_time" or bool(re.search(r"[A-Za-z]", first))
    return bool(re.search(r"[A-Za-z]", first))


def _forensic_csv_diagnostics(csv_payload: bytes, dataset: str) -> dict[str, Any]:
    result = _empty_forensics()
    try:
        decoded = csv_payload.decode("utf-8-sig", "replace")
        rows = [
            row for row in csv.reader(io.StringIO(decoded, newline=""))
            if row and any(cell.strip() for cell in row)
        ]
        if not rows:
            result["diagnostic_note"] = "CSV contains no non-empty rows"
            return result
        header = _forensic_header_detected(rows[0], dataset)
        data_rows = rows[1:] if header else rows
        result.update({
            "columns_detected": len(rows[0]),
            "header_detected": header,
            "header_preview": rows[0] if header else None,
            "first_rows_preview": data_rows[:3],
            "row_count_detected": len(data_rows),
            "row_count_complete": True,
            "diagnostic_note": None,
        })
    except Exception as exc:
        result["diagnostic_note"] = f"{type(exc).__name__}: {exc}"
    return result


def _diagnose_zip_payload(
    zip_payload: bytes | None,
    dataset: str,
) -> dict[str, Any]:
    result = _empty_forensics()
    if zip_payload is None:
        return result
    try:
        with zipfile.ZipFile(io.BytesIO(zip_payload), "r") as archive:
            members = archive.infolist()
            csv_members = [
                info for info in members
                if not info.is_dir() and info.filename.lower().endswith(".csv")
            ]
            result["zip_member_count"] = len(members)
            result["csv_member_count"] = len(csv_members)
            if not csv_members:
                result["diagnostic_note"] = "ZIP has no CSV member to inspect"
                return result
            info = csv_members[0]
            result["csv_member_name"] = info.filename
            result["csv_uncompressed_bytes"] = info.file_size
            if info.file_size > FORENSIC_CSV_PREVIEW_MAX_BYTES:
                result["diagnostic_note"] = (
                    f"forensic CSV preview capped at {FORENSIC_CSV_PREVIEW_MAX_BYTES} bytes; "
                    f"member declares {info.file_size} bytes"
                )
                return result
            with archive.open(info, "r") as member:
                csv_payload = member.read(FORENSIC_CSV_PREVIEW_MAX_BYTES + 1)
            if len(csv_payload) > FORENSIC_CSV_PREVIEW_MAX_BYTES:
                result["diagnostic_note"] = "forensic CSV preview exceeded its byte cap"
                return result
            result.update(_forensic_csv_diagnostics(csv_payload, dataset))
            result["csv_member_name"] = info.filename
            result["zip_member_count"] = len(members)
            result["csv_member_count"] = len(csv_members)
            result["csv_uncompressed_bytes"] = info.file_size
            return result
    except Exception as exc:
        result["diagnostic_note"] = f"{type(exc).__name__}: {exc}"
        return result


def _failed_archive_path(spec: ObjectSpec, *, partial: bool = False) -> str:
    key_path = PurePosixPath(spec.key)
    filename = key_path.name + (".partial" if partial else "")
    return str(PurePosixPath("failed") / key_path.parent / filename)


class _ObjectValidationFailure(FetchError):
    def __init__(
        self,
        spec: ObjectSpec,
        status: str,
        original: BaseException,
        forensics: Mapping[str, Any],
        failed_archive_path: str | None,
    ) -> None:
        self.spec = spec
        self.status = status
        self.failure_class = (
            getattr(original, "original_class", None) or type(original).__name__
        )
        self.failure_message = str(original)
        self.forensics = dict(forensics)
        self.failed_archive_path = failed_archive_path
        super().__init__(
            f"{status} at {spec.key}: {self.failure_class}: {self.failure_message}"
        )

    def as_record(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "reason": self.failure_message,
            "failure_class": self.failure_class,
            "failure_message": self.failure_message,
            "columns_detected": self.forensics.get("columns_detected"),
            "header_detected": self.forensics.get("header_detected"),
            "first_rows_preview": self.forensics.get("first_rows_preview", []),
            "row_count_detected": self.forensics.get("row_count_detected"),
            "forensics": self.forensics,
            "failed_archive_path": self.failed_archive_path,
            "object_key": self.spec.key,
        }


def _object_failure(
    spec: ObjectSpec,
    store: OutputStore,
    original: BaseException,
    limits: FetchLimits,
    *,
    zip_payload: bytes | None = None,
    partial: bool = False,
) -> _ObjectValidationFailure:
    if isinstance(original, _ChecksumMismatch):
        status = "CHECKSUM_MISMATCH"
    elif isinstance(original, _DuplicateConflict):
        status = "DUPLICATE_CONFLICT"
    elif isinstance(original, PayloadTooLarge):
        status = "OVERSIZE_BLOCKED"
    elif isinstance(original, (_SchemaFailure, SchemaMismatch, ArchiveError, zipfile.BadZipFile)):
        status = "SCHEMA_MISMATCH"
    else:
        status = "OBJECT_FAILURE"
    failed_path = None
    if zip_payload is not None:
        failed_path = store.write_bytes(
            _failed_archive_path(spec, partial=partial), zip_payload
        )
    diagnostics = _diagnose_zip_payload(zip_payload, spec.dataset)
    return _ObjectValidationFailure(
        spec, status, original, diagnostics, failed_path
    )


def _load_cached(
    spec: ObjectSpec,
    record: Mapping[str, Any],
    store: OutputStore,
    limits: FetchLimits,
) -> ParsedCSV:
    relative = record.get("archive_path")
    expected = record.get("checksum_expected_sha256")
    if not isinstance(relative, str) or not isinstance(expected, str):
        raise PlanError("verified checkpoint entry is missing its cached archive metadata")
    payload = store.read_bytes(relative, limits.max_zip_bytes)
    rebuilt, parsed = _parse_verified_zip(spec, payload, expected, limits)
    if rebuilt["source_zip_sha256"] != record.get("source_zip_sha256"):
        raise PlanError("cached ZIP hash differs from checkpoint")
    return parsed


def _retry_delay(attempt: int, limits: FetchLimits) -> float:
    exponent = max(0, attempt - 1)
    return min(limits.backoff_base_seconds * (2 ** exponent), limits.backoff_max_seconds)


def _next_retry_utc(attempt: int, limits: FetchLimits, now: datetime) -> str:
    return (now + timedelta(seconds=_retry_delay(attempt, limits))).astimezone(
        timezone.utc
    ).isoformat()


def _utc_now(wall_clock: Callable[[], datetime]) -> datetime:
    value = wall_clock()
    if value.tzinfo is None:
        raise ValueError("wall_clock must return an aware datetime")
    return value.astimezone(timezone.utc)


def _fetch_one(
    spec: ObjectSpec,
    client: ArchiveHTTPClient,
    store: OutputStore,
    limits: FetchLimits,
) -> tuple[dict[str, Any], ParsedCSV | None]:
    try:
        checksum_response = client.get(spec.checksum_url, max_bytes=CHECKSUM_MAX_BYTES)
    except PayloadTooLarge as exc:
        raise _object_failure(spec, store, exc, limits) from exc
    if checksum_response.status == 404:
        return _absence_record(spec, source="checksum"), None
    if checksum_response.status == 429 or 500 <= checksum_response.status <= 599:
        raise RetryableStop(f"checksum GET returned HTTP {checksum_response.status}")
    if checksum_response.status in (403, 451):
        raise HostStop(f"archive host refused access: HTTP {checksum_response.status}")
    if checksum_response.status != 200:
        raise TransportFailure(f"checksum GET returned HTTP {checksum_response.status}")

    try:
        expected = parse_checksum(checksum_response.body, spec.filename)
    except (ArchiveError, UnicodeDecodeError) as exc:
        wrapped = _SchemaFailure(str(exc), original_class=type(exc).__name__)
        raise _object_failure(spec, store, wrapped, limits) from exc

    try:
        zip_response = client.get(spec.url, max_bytes=limits.max_zip_bytes)
    except PayloadTooLarge as exc:
        raise _object_failure(
            spec, store, exc, limits, zip_payload=exc.payload, partial=True
        ) from exc
    if zip_response.status == 404:
        return _absence_record(
            spec,
            source="zip",
            checksum_expected_sha256=expected,
        ), None
    if zip_response.status == 429 or 500 <= zip_response.status <= 599:
        raise RetryableStop(f"ZIP GET returned HTTP {zip_response.status}")
    if zip_response.status in (403, 451):
        raise HostStop(f"archive host refused access: HTTP {zip_response.status}")
    if zip_response.status != 200:
        raise TransportFailure(f"ZIP GET returned HTTP {zip_response.status}")

    zip_payload = zip_response.body
    try:
        if len(zip_payload) > limits.max_zip_bytes:
            raise PayloadTooLarge(
                "ZIP exceeds configured download maximum", payload=zip_payload
            )
        record, parsed = _parse_verified_zip(spec, zip_payload, expected, limits)
    except Exception as exc:
        raise _object_failure(
            spec, store, exc, limits, zip_payload=zip_payload
        ) from exc

    record["archive_path"] = store.write_bytes(_cache_relative_path(spec), zip_payload)
    return record, parsed


def _iso_utc_from_ms(timestamp_ms: int) -> str:
    return datetime.fromtimestamp(
        timestamp_ms / 1000, tz=timezone.utc
    ).isoformat().replace("+00:00", "Z")


def _row_values(row: Mapping[str, Any] | None) -> dict[str, str] | None:
    if row is None:
        return None
    return {
        field: str(row[field])
        for field in ("open", "high", "low", "close")
        if field in row
    }


def _decimal_to_text(value: Any) -> str:
    from decimal import Decimal
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    if number == 0:
        return "0"
    return format(number.normalize(), "f")


def _deviation_pct(value: Any, reference: Any) -> Any:
    from decimal import Decimal
    actual = _decimal_from_text(value)
    expected = _decimal_from_text(reference)
    if expected == 0:
        return Decimal(0) if actual == 0 else Decimal("Infinity")
    return abs(actual - expected) / abs(expected) * Decimal(100)


def _max_ohlc_deviation(
    row: Mapping[str, Any],
    reference: Mapping[str, Any],
) -> tuple[Any, dict[str, str]]:
    """Maximum relative deviation across OHLC, plus a per-field breakdown."""
    deviations = {
        field: _deviation_pct(row[field], reference[field])
        for field in ("open", "high", "low", "close")
    }
    maximum = max(deviations.values())
    return maximum, {
        field: _decimal_to_text(value)
        for field, value in deviations.items()
    }


def _is_within(value: Any, threshold: float) -> bool:
    if value is None:
        return False
    from decimal import Decimal
    return value <= Decimal(str(threshold))


def _compare_derived(
    source_rows: Sequence[Mapping[str, Any]],
    direct_rows: Sequence[Mapping[str, Any]],
    dataset: str,
    interval_ms: int,
    *,
    klines_rows: Sequence[Mapping[str, Any]] | None = None,
    reference_tolerance_pct: float = 1.0,
    archive_anomaly_threshold_pct: float = 2.0,
    reference_large_deviation_threshold_pct: float = 10.0,
    archive_anomaly_buckets: Sequence[int] | set[int] = (),
    tolerance_pct: float | None = None,
) -> dict[str, Any]:
    """Compare direct archive bars to 1h-derived OHLC and contract-kline referee.

    tolerance_pct remains a backwards-compatible alias for older callers.
    """
    if tolerance_pct is not None:
        reference_tolerance_pct = tolerance_pct
    derived, discarded = aggregate_ohlcv_1h(source_rows, interval_ms, dataset)
    derived_map = {row["open_time"]: row for row in derived}
    direct_map = {
        normalize_timestamp(row["open_time"], "ms"): row for row in direct_rows
    }
    discarded_map = {item["open_time"]: item for item in discarded}
    reference_map: dict[int, Mapping[str, Any]] = {}
    if klines_rows is not None:
        reference_rows, _ = aggregate_ohlcv_1h(
            klines_rows, interval_ms, "klines"
        )
        reference_map = {row["open_time"]: row for row in reference_rows}
    elif dataset == "klines":
        # The derived result is itself aggregated from contract klines 1h,
        # so it is the direct-sample referee for the klines validation family.
        reference_map = derived_map

    bucket_results: list[dict[str, Any]] = []
    known_gaps: list[dict[str, Any]] = []
    mismatches: list[dict[str, Any]] = []
    statuses: list[str] = []
    matched_buckets = 0
    anomaly_open_times: list[int] = []
    for open_time in sorted(
        set(derived_map) | set(direct_map) | set(discarded_map)
    ):
        lhs = derived_map.get(open_time)
        rhs = direct_map.get(open_time)
        reference = reference_map.get(open_time)
        result: dict[str, Any] = {
            "open_time_ms": open_time,
            "open_time_utc": _iso_utc_from_ms(open_time),
            "derived_values": _row_values(lhs),
            "direct_values": _row_values(rhs),
            "klines_ohlc": _row_values(reference),
            "derived_deviation_pct": None,
            "direct_deviation_pct": None,
            "derived_ohlc_deviation_pct": None,
            "direct_ohlc_deviation_pct": None,
            "reference_deviation_pct": None,
            "reference_deviation_flags": [],
            "direct_ignored": False,
            "reference_tolerance_pct": reference_tolerance_pct,
            "archive_anomaly_threshold_pct": archive_anomaly_threshold_pct,
            "reference_large_deviation_threshold_pct": reference_large_deviation_threshold_pct,
            "different_fields": [],
        }

        if open_time in discarded_map:
            gap = discarded_map[open_time]
            missing = list(gap["missing_open_times"])
            gap_record = {
                "dataset": dataset,
                "interval": "4h" if interval_ms == 4 * 3_600_000 else "1d",
                "bucket_open_time_ms": open_time,
                "bucket_open_time_utc": _iso_utc_from_ms(open_time),
                "missing_open_times_ms": missing,
                "missing_open_times_utc": [
                    _iso_utc_from_ms(value) for value in missing
                ],
                "reason": "MISSING_1H_SOURCE_CANDLES",
                "core_reason": gap["reason"],
            }
            known_gaps.append(gap_record)
            result.update({
                "bucket_status": "INCOMPLETE",
                "reason": "MISSING_1H_SOURCE_CANDLES",
                "missing_open_times_ms": missing,
                "direct_ignored": rhs is not None,
            })
            statuses.append("INCOMPLETE")
            bucket_results.append(result)
            continue

        if lhs is None:
            result.update({
                "bucket_status": "DIRECT_ONLY",
                "reason": "NO_COMPLETE_1H_DERIVED_BUCKET",
                "direct_ignored": True,
            })
            statuses.append("DIRECT_ONLY")
            bucket_results.append(result)
            continue
        if rhs is None:
            result.update({
                "bucket_status": "DIRECT_MISSING",
                "reason": "NO_DIRECT_VALIDATION_BUCKET",
            })
            statuses.append("DIRECT_MISSING")
            bucket_results.append(result)
            continue

        matched_buckets += 1
        different_fields: list[str] = []
        comparison_fields = ["open", "high", "low", "close"]
        if dataset == "klines":
            comparison_fields.extend([
                "volume", "quote_asset_volume", "number_of_trades",
                "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume",
            ])
        for field in comparison_fields:
            left = int(lhs[field]) if field == "number_of_trades" else _decimal_from_text(lhs[field])
            right = int(rhs[field]) if field == "number_of_trades" else _decimal_from_text(rhs[field])
            if left != right:
                different_fields.append(field)
                if len(mismatches) < 100:
                    mismatches.append({
                        "open_time": open_time,
                        "field": field,
                        "derived": str(left),
                        "direct": str(right),
                    })
        result["different_fields"] = different_fields

        derived_deviation = None
        direct_deviation = None
        if reference is not None:
            derived_deviation, derived_field_deviations = _max_ohlc_deviation(
                lhs, reference
            )
            direct_deviation, direct_field_deviations = _max_ohlc_deviation(
                rhs, reference
            )
            result["derived_deviation_pct"] = _decimal_to_text(derived_deviation)
            result["direct_deviation_pct"] = _decimal_to_text(direct_deviation)
            result["derived_ohlc_deviation_pct"] = derived_field_deviations
            result["direct_ohlc_deviation_pct"] = direct_field_deviations
            result["reference_deviation_pct"] = _decimal_to_text(derived_deviation)

        # Equal derived/direct OHLC is a validated PASS. For mark/index, the
        # contract-kline comparison is diagnostic only: it must not turn an
        # internally consistent mark/index series into an unresolved mismatch.
        if not different_fields:
            bucket_status = "PASS"
            if (
                dataset in {"markPriceKlines", "indexPriceKlines"}
                and reference is not None
            ):
                reference_flags: list[str] = []
                if not _is_within(derived_deviation, reference_tolerance_pct):
                    reference_flags.append("REFERENCE_DEVIATION_NOTED")
                if not _is_within(
                    derived_deviation, reference_large_deviation_threshold_pct
                ):
                    reference_flags.append("REFERENCE_DEVIATION_LARGE")
                result["reference_deviation_flags"] = reference_flags
        elif dataset in {"klines", "markPriceKlines", "indexPriceKlines"}:
            # Arbitration is meaningful only when direct and derived samples
            # disagree. An unresolved mismatch remains blocking only in this branch.
            if (
                dataset in {"markPriceKlines", "indexPriceKlines"}
                and (
                    reference is None
                    or not _is_within(derived_deviation, reference_tolerance_pct)
                )
            ):
                bucket_status = "MISMATCH_UNRESOLVED"
            elif _is_within(direct_deviation, reference_tolerance_pct):
                bucket_status = "DIFFERENCE_WITHIN_REFERENCE_NOISE"
            elif _is_within(direct_deviation, archive_anomaly_threshold_pct):
                bucket_status = "AMBIGUOUS_DIRECT_DEVIATION"
            else:
                bucket_status = "PASS_WITH_ARCHIVE_ANOMALY"
        elif dataset == "premiumIndexKlines":
            bucket_status = (
                "ANOMALY_FLAGGED"
                if open_time in set(archive_anomaly_buckets)
                else "DIFFERENCE_UNARBITRATED"
            )
        else:
            bucket_status = "MISMATCH_UNRESOLVED"

        result["bucket_status"] = bucket_status
        if bucket_status == "PASS_WITH_ARCHIVE_ANOMALY":
            anomaly_open_times.append(open_time)
        statuses.append(bucket_status)
        bucket_results.append(result)

    if "MISMATCH_UNRESOLVED" in statuses:
        overall_status = "MISMATCH_UNRESOLVED"
    elif "INCOMPLETE" in statuses:
        overall_status = "INCOMPLETE"
    elif not statuses:
        overall_status = "INSUFFICIENT_OVERLAP"
    elif "DIRECT_MISSING" in statuses or "DIRECT_ONLY" in statuses:
        overall_status = "PASS_WITH_FLAGS"
    elif any(status != "PASS" for status in statuses):
        overall_status = "PASS_WITH_FLAGS"
    elif matched_buckets:
        overall_status = "PASS"
    else:
        overall_status = "INSUFFICIENT_OVERLAP"

    return {
        "dataset": dataset,
        "interval": "4h" if interval_ms == 4 * 3_600_000 else "1d",
        "status": overall_status,
        "reference_tolerance_pct": reference_tolerance_pct,
        "archive_anomaly_threshold_pct": archive_anomaly_threshold_pct,
        "reference_large_deviation_threshold_pct": reference_large_deviation_threshold_pct,
        "reference_deviation_large_buckets": [
            {
                "open_time_ms": item["open_time_ms"],
                "open_time_utc": item["open_time_utc"],
                "reference_deviation_pct": item["reference_deviation_pct"],
            }
            for item in bucket_results
            if "REFERENCE_DEVIATION_LARGE" in item.get("reference_deviation_flags", [])
        ],
        "matched_buckets": matched_buckets,
        "derived_bucket_count": len(derived),
        "direct_bucket_count": len(direct_map),
        "derived_only_count": len(set(derived_map) - set(direct_map)),
        "direct_only_count": len(set(direct_map) - set(derived_map)),
        "discarded_incomplete_bucket_count": len(discarded),
        "discarded_incomplete_buckets_preview": [
            {
                "open_time": item["open_time"],
                "reason": item["reason"],
                "missing_open_times": list(item["missing_open_times"]),
            }
            for item in discarded[:100]
        ],
        "known_gaps": known_gaps,
        "bucket_results": bucket_results,
        "anomaly_bucket_open_times_ms": anomaly_open_times,
        "mismatches_preview": mismatches,
        "bucket_status_counts": {
            status: statuses.count(status) for status in sorted(set(statuses))
        },
    }


def _decimal_from_text(value: Any):
    from decimal import Decimal, InvalidOperation
    try:
        return value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise SchemaMismatch(f"invalid decimal in direct sample: {value}") from exc


def _build_aggregation_report(
    plan: Sequence[ObjectSpec],
    parsed_by_key: Mapping[str, ParsedCSV],
    *,
    reference_tolerance_pct: float = 1.0,
    archive_anomaly_threshold_pct: float = 2.0,
    reference_large_deviation_threshold_pct: float = 10.0,
    tolerance_pct: float | None = None,
) -> list[dict[str, Any]]:
    if tolerance_pct is not None:
        reference_tolerance_pct = tolerance_pct
    reports: list[dict[str, Any]] = []
    source_specs = {
        dataset: next((
            item for item in plan
            if item.dataset == dataset and item.interval == "1h" and item.role == "primary_1h"
        ), None)
        for dataset in PRICE_FAMILIES
    }
    klines_spec = source_specs.get("klines")
    klines_source = (
        parsed_by_key.get(klines_spec.key) if klines_spec is not None else None
    )
    anomalies_by_interval: dict[str, set[int]] = {"4h": set(), "1d": set()}
    intervals = (("4h", 4 * 3_600_000), ("1d", 24 * 3_600_000))

    def missing_source_reports(dataset: str, reason: str) -> None:
        for interval, _ in intervals:
            reports.append({
                "dataset": dataset,
                "interval": interval,
                "status": "MISSING_SOURCE",
                "reason": reason,
            })

    def missing_direct_report(dataset: str, interval: str, reason: str) -> None:
        reports.append({
            "dataset": dataset,
            "interval": interval,
            "status": "MISSING_DIRECT_SAMPLE",
            "reason": reason,
        })

    # Klines, mark and index are adjudicated first. The full derived klines OHLC
    # for the same bucket is the reference for both mark and index.
    for dataset in ("klines", "markPriceKlines", "indexPriceKlines"):
        source_spec = source_specs.get(dataset)
        if source_spec is None:
            missing_source_reports(dataset, "PRIMARY_1H_SOURCE_NOT_IN_PLAN")
            continue
        source = parsed_by_key.get(source_spec.key)
        if source is None:
            missing_source_reports(dataset, "PRIMARY_1H_ARCHIVE_ABSENT_OR_UNAVAILABLE")
            continue
        if dataset in {"markPriceKlines", "indexPriceKlines"} and klines_source is None:
            missing_source_reports(dataset, "CONTRACT_KLINES_REFERENCE_UNAVAILABLE")
            continue

        for interval, milliseconds in intervals:
            direct_spec = next((
                item for item in plan
                if item.dataset == dataset and item.interval == interval
                and item.role == f"direct_validation_{interval}"
            ), None)
            if direct_spec is None:
                missing_direct_report(dataset, interval, "DIRECT_VALIDATION_OBJECT_NOT_IN_PLAN")
                continue
            direct = parsed_by_key.get(direct_spec.key)
            if direct is None:
                missing_direct_report(dataset, interval, "DIRECT_VALIDATION_ARCHIVE_ABSENT_OR_UNAVAILABLE")
                continue
            reference_rows = (
                klines_source.rows
                if dataset in {"markPriceKlines", "indexPriceKlines"}
                and klines_source is not None
                else None
            )
            comparison = _compare_derived(
                source.rows,
                direct.rows,
                dataset,
                milliseconds,
                klines_rows=reference_rows,
                reference_tolerance_pct=reference_tolerance_pct,
                archive_anomaly_threshold_pct=archive_anomaly_threshold_pct,
                reference_large_deviation_threshold_pct=reference_large_deviation_threshold_pct,
            )
            reports.append(comparison)
            if dataset in {"markPriceKlines", "indexPriceKlines"}:
                anomaly_times = {
                    item["open_time_ms"]
                    for item in comparison.get("bucket_results", [])
                    if item.get("bucket_status") == "PASS_WITH_ARCHIVE_ANOMALY"
                }
                anomalies_by_interval[interval].update(anomaly_times)

    # Premium lacks a reference series. Only a same-bucket mark/index archive
    # anomaly may flag it; other disagreements are explicitly unarbitrated.
    dataset = "premiumIndexKlines"
    source_spec = source_specs.get(dataset)
    if source_spec is None:
        missing_source_reports(dataset, "PRIMARY_1H_SOURCE_NOT_IN_PLAN")
    else:
        source = parsed_by_key.get(source_spec.key)
        if source is None:
            missing_source_reports(dataset, "PRIMARY_1H_ARCHIVE_ABSENT_OR_UNAVAILABLE")
        else:
            for interval, milliseconds in intervals:
                direct_spec = next((
                    item for item in plan
                    if item.dataset == dataset and item.interval == interval
                    and item.role == f"direct_validation_{interval}"
                ), None)
                if direct_spec is None:
                    missing_direct_report(dataset, interval, "DIRECT_VALIDATION_OBJECT_NOT_IN_PLAN")
                    continue
                direct = parsed_by_key.get(direct_spec.key)
                if direct is None:
                    missing_direct_report(dataset, interval, "DIRECT_VALIDATION_ARCHIVE_ABSENT_OR_UNAVAILABLE")
                    continue
                reports.append(_compare_derived(
                    source.rows,
                    direct.rows,
                    dataset,
                    milliseconds,
                    reference_tolerance_pct=reference_tolerance_pct,
                    archive_anomaly_threshold_pct=archive_anomaly_threshold_pct,
                    reference_large_deviation_threshold_pct=reference_large_deviation_threshold_pct,
                    archive_anomaly_buckets=anomalies_by_interval[interval],
                ))
    return reports

def _build_absences_by_symbol_and_dataset(
    objects: Sequence[Mapping[str, Any] | None],
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    absences: dict[str, dict[str, list[dict[str, Any]]]] = {}
    absence_statuses = {
        "ABSENT_CONFIRMED",
        "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE",
        "ABSENCE_INCONSISTENT",
    }
    for record in objects:
        if not isinstance(record, Mapping) or record.get("status") not in absence_statuses:
            continue
        symbol = str(record.get("symbol") or "UNKNOWN")
        dataset = str(record.get("dataset") or "UNKNOWN")
        absences.setdefault(symbol, {}).setdefault(dataset, []).append({
            key: record.get(key)
            for key in (
                "status", "reason", "period_start", "archive_period_end_date",
                "contract_launch_date", "contract_launch_date_source",
                "contract_launch_date_source_url", "contract_launch_date_source_type",
                "contract_launch_date_source_official", "absence_source",
                "absence_expected_by_launch_date", "absence_blocks_pilot", "object_key",
            )
        })
    return absences


def _build_metrics_manifest(
    objects: Sequence[Mapping[str, Any] | None],
    symbol: str,
    generated_at_utc: str,
) -> dict[str, Any]:
    metric_series: list[dict[str, Any]] = []
    for item in objects:
        if not isinstance(item, Mapping) or item.get("dataset") != "metrics":
            continue
        metric_series.append({
            "symbol": item.get("symbol", symbol),
            "dataset": "metrics",
            "period_start": item.get("period_start"),
            "status": item.get("status"),
            "source_zip_sha256": item.get("source_zip_sha256"),
            "checksum_verified": item.get("status") == "VERIFIED",
            "row_count": item.get("column_profile_row_count", item.get("row_count", 0)),
            "column_fill_counts": item.get("column_fill_counts", {}),
            "column_status": item.get("column_status", {}),
            "column_availability": item.get("column_availability", {}),
        })

    per_column: dict[str, Any] = {}
    for field in METRICS_COLUMNS:
        periods = []
        for item in metric_series:
            counts = item.get("column_fill_counts", {})
            total = int(item.get("row_count") or 0)
            fill = int(counts.get(field, 0))
            state = item.get("column_status", {}).get(field, "EMPTY")
            periods.append({
                "period_start": item.get("period_start"),
                "row_count": total,
                "fill_count": fill,
                "status": state,
                "availability": "UNAVAILABLE" if state == "EMPTY" else state,
            })
        available_periods = [
            p["period_start"] for p in periods if p["fill_count"] > 0
        ]
        per_column[field] = {
            "periods": periods,
            "first_available_period": min(available_periods) if available_periods else None,
            "last_available_period": max(available_periods) if available_periods else None,
            "availability": "AVAILABLE" if available_periods else "UNAVAILABLE",
        }

    return {
        "schema_version": 1,
        "pipeline_version": "usdm_archive_fetch/1.1",
        "generated_at_utc": generated_at_utc,
        "symbols": [symbol],
        "series": metric_series,
        "metrics_column_availability": per_column,
    }


def run_pilot(
    output_dir: str | os.PathLike[str],
    *,
    transport: Transport | None = None,
    month: date | None = None,
    symbol: str = "BTCUSDT",
    limits: FetchLimits | None = None,
    plan: Sequence[ObjectSpec] | None = None,
    stop_requested: Callable[[], bool] | None = None,
    monotonic_clock: Callable[[], float] = time.monotonic,
    sleeper: Callable[[float], None] = time.sleep,
    wall_clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> dict[str, Any]:
    """Run or resume a bounded pilot using an injected or stdlib transport."""
    if symbol not in ALLOWED_SYMBOLS:
        raise ValueError(f"unsupported USD-M symbol: {symbol}")
    effective_limits = limits or FetchLimits()
    effective_plan = tuple(plan) if plan is not None else build_pilot_plan(month, symbol=symbol)
    if not effective_plan:
        raise PlanError("pilot plan is empty")
    plan_symbols = {item.symbol for item in effective_plan}
    if plan_symbols != {symbol}:
        raise PlanError(
            f"pilot plan symbol {sorted(plan_symbols)} does not match selected symbol {symbol}"
        )
    for item in effective_plan:
        if not is_allowed_archive_url(item.url) or not is_allowed_archive_url(item.checksum_url):
            raise SecurityError("pilot plan generated a non-official URL")
    estimate = pilot_budget_estimate(effective_plan, effective_limits)

    # Cache and checkpoint state are isolated in a symbol-named subdirectory.
    store = OutputStore(Path(output_dir) / symbol)
    plan_id = _plan_identity(effective_plan, symbol)
    if store.checkpoint_path.exists():
        checkpoint = store.read_json(CHECKPOINT_FILENAME)
        if (
            checkpoint.get("schema_version") != 2
            or checkpoint.get("symbol") != symbol
            or checkpoint.get("plan_id_sha256") != plan_id
        ):
            raise PlanError("checkpoint schema, symbol or pilot plan does not match this run")
        cursor = checkpoint.get("cursor")
        objects = checkpoint.get("objects")
        if not isinstance(cursor, int) or not 0 <= cursor <= len(effective_plan):
            raise PlanError("checkpoint cursor is invalid")
        if not isinstance(objects, list) or len(objects) != len(effective_plan):
            raise PlanError("checkpoint object list is invalid")
    else:
        checkpoint = _new_checkpoint(effective_plan, plan_id)
        cursor = 0
        objects = checkpoint["objects"]
        store.write_json(CHECKPOINT_FILENAME, checkpoint)

    # Rehydrate parsed rows from checksum-verified ZIPs saved within output_dir.
    parsed_by_key: dict[str, ParsedCSV] = {}
    for index in range(cursor):
        record = objects[index]
        if not isinstance(record, Mapping) or record.get("status") not in {
            "VERIFIED",
            "ABSENT_CONFIRMED",
            "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE",
        }:
            raise PlanError(f"checkpoint cursor advanced past unfinished object {index}")
        if record.get("status") == "VERIFIED":
            try:
                parsed_by_key[effective_plan[index].key] = _load_cached(
                    effective_plan[index], record, store, effective_limits
                )
            except (OSError, FetchError, ArchiveError, ValueError):
                cursor = index
                objects[index:] = [None for _ in effective_plan[index:]]
                break

    budget = RequestBudget(
        effective_limits, clock=monotonic_clock, sleeper=sleeper
    )
    client = ArchiveHTTPClient(
        transport or UrllibTransport(), effective_limits, budget,
        stop_requested=stop_requested,
    )
    stop_reason: str | None = None
    started_at = _utc_now(wall_clock)
    state = "IN_PROGRESS"

    try:
        while cursor < len(effective_plan):
            spec = effective_plan[cursor]
            if stop_requested is not None and stop_requested():
                raise HostStop("operator/host stop instruction received")

            previous = objects[cursor] if isinstance(objects[cursor], Mapping) else {}
            attempts = int(previous.get("retry_attempts", 0))
            next_retry = previous.get("next_retry_at_utc")
            if next_retry:
                retry_at = datetime.fromisoformat(str(next_retry).replace("Z", "+00:00"))
                if _utc_now(wall_clock) < retry_at:
                    raise HostStop(f"retry backoff active until {next_retry}")

            try:
                record, parsed = _fetch_one(spec, client, store, effective_limits)
            except _ObjectValidationFailure as exc:
                objects[cursor] = exc.as_record()
                raise HostStop(str(exc)) from exc
            except RetryableStop as exc:
                attempts += 1
                record = {
                    "status": "PENDING",
                    "reason": str(exc),
                    "retry_attempts": attempts,
                    "next_retry_at_utc": _next_retry_utc(
                        attempts, effective_limits, _utc_now(wall_clock)
                    ),
                    "object_key": spec.key,
                }
                objects[cursor] = record
                raise
            except BudgetExceeded as exc:
                objects[cursor] = {
                    "status": "PENDING",
                    "reason": str(exc),
                    "retry_attempts": attempts,
                    "object_key": spec.key,
                }
                raise
            except HostStop as exc:
                objects[cursor] = {
                    "status": "PENDING",
                    "reason": str(exc),
                    "retry_attempts": attempts,
                    "object_key": spec.key,
                }
                raise
            except _ChecksumMismatch as exc:
                record = {
                    "status": "CHECKSUM_MISMATCH",
                    "reason": str(exc),
                    "checksum_expected_sha256": exc.expected,
                    "source_zip_sha256": exc.observed,
                    "object_key": spec.key,
                }
                objects[cursor] = record
                raise HostStop(f"integrity failure at {spec.key}: {exc}") from exc
            except _DuplicateConflict as exc:
                objects[cursor] = {
                    "status": "DUPLICATE_CONFLICT",
                    "reason": str(exc),
                    "object_key": spec.key,
                }
                raise HostStop(f"metrics duplicate conflict at {spec.key}") from exc
            except (_SchemaFailure, SchemaMismatch, PayloadTooLarge) as exc:
                objects[cursor] = {
                    "status": "SCHEMA_MISMATCH",
                    "reason": str(exc),
                    "failure_class": type(exc).__name__,
                    "failure_message": str(exc),
                    "forensics": _empty_forensics(),
                    "object_key": spec.key,
                }
                raise HostStop(
                    f"schema/archive validation failed at {spec.key}: "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
            except Exception as exc:
                objects[cursor] = {
                    "status": "OBJECT_FAILURE",
                    "reason": str(exc),
                    "failure_class": type(exc).__name__,
                    "failure_message": str(exc),
                    "forensics": _empty_forensics(),
                    "object_key": spec.key,
                }
                raise HostStop(
                    f"OBJECT_FAILURE at {spec.key}: {type(exc).__name__}: {exc}"
                ) from exc

            objects[cursor] = record
            if record.get("status") == "VERIFIED":
                assert parsed is not None
                parsed_by_key[spec.key] = parsed
                record["archive_path"] = record.get("archive_path")
            # Only pre-availability checksum 404s are non-blocking confirmed absences.
            if record.get("status") == "ABSENCE_INCONSISTENT":
                raise HostStop(
                    f"archive absence is inconsistent at {spec.key}: "
                    f"{record.get('reason')}"
                )
            if record.get("status") not in {
                "VERIFIED",
                "ABSENT_CONFIRMED",
                "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE",
            }:
                raise HostStop(f"unexpected object status: {record.get('status')}")

            cursor += 1
            checkpoint["cursor"] = cursor
            checkpoint["objects"] = objects
            checkpoint["updated_at_utc"] = _utc_now(wall_clock).isoformat()
            checkpoint["execution"] = {
                "requests_used": budget.request_count,
                "started_at_utc": started_at.isoformat(),
                "last_progress_at_utc": _utc_now(wall_clock).isoformat(),
                "configured_max_requests": effective_limits.max_requests,
                "configured_deadline_seconds": effective_limits.deadline_seconds,
            }
            store.write_json(CHECKPOINT_FILENAME, checkpoint)

        if cursor >= len(effective_plan):
            state = "COMPLETE"
    except (RetryableStop, BudgetExceeded, HostStop, SecurityError, TransportFailure, PayloadTooLarge) as exc:
        stop_reason = str(exc)
        state = "HALTED"
    except KeyboardInterrupt:
        stop_reason = "KEYBOARD_INTERRUPT"
        state = "HALTED"
        if cursor < len(effective_plan) and not isinstance(objects[cursor], Mapping):
            objects[cursor] = {
                "status": "PENDING",
                "reason": stop_reason,
                "failure_class": "KeyboardInterrupt",
                "failure_message": stop_reason,
                "forensics": _empty_forensics(),
                "object_key": effective_plan[cursor].key,
            }
    except Exception as exc:
        stop_reason = f"UNEXPECTED_ERROR: {type(exc).__name__}: {exc}"
        state = "HALTED"
        if cursor < len(effective_plan) and not isinstance(objects[cursor], Mapping):
            objects[cursor] = {
                "status": "OBJECT_FAILURE",
                "reason": str(exc),
                "failure_class": type(exc).__name__,
                "failure_message": str(exc),
                "forensics": _empty_forensics(),
                "object_key": effective_plan[cursor].key,
            }

    if state == "COMPLETE" and any(
        isinstance(item, Mapping)
        and item.get("status") in {
            "ABSENT_CONFIRMED",
            "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE",
        }
        for item in objects
    ):
        state = "COMPLETE_WITH_ABSENCES"

    checkpoint["symbol"] = symbol
    checkpoint["cursor"] = cursor
    checkpoint["objects"] = objects
    checkpoint["status"] = state
    checkpoint["stop_reason"] = stop_reason
    checkpoint["updated_at_utc"] = _utc_now(wall_clock).isoformat()
    checkpoint["execution"] = {
        "requests_used": budget.request_count,
        "started_at_utc": started_at.isoformat(),
        "finished_at_utc": _utc_now(wall_clock).isoformat(),
        "configured_max_requests": effective_limits.max_requests,
        "configured_deadline_seconds": effective_limits.deadline_seconds,
        "minimum_seconds_between_requests": effective_limits.request_interval_seconds,
        "user_agent": USER_AGENT,
    }
    store.write_json(CHECKPOINT_FILENAME, checkpoint)

    aggregation = _build_aggregation_report(
        effective_plan,
        parsed_by_key,
        reference_tolerance_pct=effective_limits.reference_tolerance_pct,
        archive_anomaly_threshold_pct=effective_limits.archive_anomaly_threshold_pct,
        reference_large_deviation_threshold_pct=effective_limits.reference_large_deviation_threshold_pct,
    )
    known_gaps = [
        gap for item in aggregation for gap in item.get("known_gaps", [])
    ]
    checkpoint["aggregation_validation"] = aggregation
    checkpoint["known_gaps"] = known_gaps
    generated_at_utc = _utc_now(wall_clock).isoformat()
    metrics_manifest = _build_metrics_manifest(
        objects, effective_plan[0].symbol, generated_at_utc
    )
    checkpoint["manifest"] = metrics_manifest
    store.write_json(CHECKPOINT_FILENAME, checkpoint)
    store.write_json(MANIFEST_FILENAME, metrics_manifest)
    report = {
        "schema_version": 1,
        "pilot_type": "usdm_public_archive_offline_validation",
        "status": state,
        "stop_reason": stop_reason,
        "pilot_month": next(
            (item.when.strftime("%Y-%m") for item in effective_plan), None
        ),
        "symbol": symbol,
        "output_directory": str(store.root),
        "symbol_summary_by_symbol": {
            symbol: _build_symbol_summary(effective_plan, objects, symbol)
        },
        "absence_policy": {
            "rule": ABSENCE_POLICY,
            "checksum_404_blocks_pilot": False,
            "zip_404_with_valid_checksum_blocks_pilot": True,
        },
        "contract_launch_dates": {
            key: {
                "date": info["date"].isoformat(),
                "source_name": info["source_name"],
                "source_url": info["source_url"],
                "source_type": info["source_type"],
                "official": info["official"],
                "informational_only": True,
            }
            for key, info in sorted(SYMBOL_CONTRACT_START_INFO.items())
        },
        "absences_by_symbol_and_dataset": _build_absences_by_symbol_and_dataset(objects),
        "budget_estimate": estimate,
        "requests_used": budget.request_count,
        "cursor": cursor,
        "objects": objects,
        "aggregation_validation": aggregation,
        "known_gaps": known_gaps,
        "reference_tolerance_pct": effective_limits.reference_tolerance_pct,
        "archive_anomaly_threshold_pct": effective_limits.archive_anomaly_threshold_pct,
        "reference_large_deviation_threshold_pct": effective_limits.reference_large_deviation_threshold_pct,
        "reference_deviation_large_buckets": [
            {
                "dataset": item["dataset"],
                "interval": item["interval"],
                **bucket,
            }
            for item in aggregation
            for bucket in item.get("reference_deviation_large_buckets", [])
        ],
        "manifest": metrics_manifest,
        "output_manifest": MANIFEST_FILENAME,
        "output_checkpoint": CHECKPOINT_FILENAME,
        "generated_at_utc": generated_at_utc,
    }
    store.write_json(REPORT_FILENAME, report)
    return report


def _parse_month(value: str) -> date:
    if not re.fullmatch(r"\d{4}-\d{2}", value):
        raise argparse.ArgumentTypeError("month must use YYYY-MM")
    try:
        parsed = date.fromisoformat(value + "-01")
    except ValueError as exc:
        raise argparse.ArgumentTypeError("invalid YYYY-MM month") from exc
    return parsed


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the offline-designed USD-M Binance Public Data pilot (no order/trading APIs)."
    )
    parser.add_argument("--pilot", action="store_true", help="run/resume a single-symbol USD-M pilot")
    parser.add_argument(
        "--symbol", default="BTCUSDT", choices=sorted(ALLOWED_SYMBOLS),
        help="USD-M symbol to scan (default: BTCUSDT)",
    )
    parser.add_argument("--month", type=_parse_month, help="closed UTC month in YYYY-MM (default: previous month)")
    parser.add_argument(
        "--output-dir", required=True,
        help="base directory; the pilot writes to a symbol-specific subdirectory",
    )
    parser.add_argument("--max-requests", type=int, default=MAX_REQUESTS_HARD_CAP)
    parser.add_argument("--deadline-seconds", type=float, default=MAX_DEADLINE_HARD_CAP_SECONDS)
    parser.add_argument("--timeout-seconds", type=float, default=MAX_TIMEOUT_HARD_CAP_SECONDS)
    parser.add_argument("--max-zip-bytes", type=int, default=MAX_ZIP_HARD_CAP_BYTES)
    parser.add_argument(
        "--reference-tolerance-pct", type=float, default=1.0,
        help="maximum relative OHLC deviation from contract klines for derived mark/index",
    )
    parser.add_argument(
        "--archive-anomaly-threshold-pct", type=float, default=2.0,
        help="minimum relative OHLC deviation for a clearly anomalous direct archive bar",
    )
    parser.add_argument(
        "--reference-large-deviation-threshold-pct", type=float, default=10.0,
        help="high, non-blocking mark/index deviation from contract klines to list in the report",
    )
    args = parser.parse_args(argv)
    if not args.pilot:
        parser.error("only --pilot is implemented in this implementation step")
    try:
        limits = FetchLimits(
            max_requests=args.max_requests,
            deadline_seconds=args.deadline_seconds,
            timeout_seconds=args.timeout_seconds,
            max_zip_bytes=args.max_zip_bytes,
            reference_tolerance_pct=args.reference_tolerance_pct,
            archive_anomaly_threshold_pct=args.archive_anomaly_threshold_pct,
            reference_large_deviation_threshold_pct=args.reference_large_deviation_threshold_pct,
        )
        report = run_pilot(
            args.output_dir,
            month=args.month,
            symbol=args.symbol,
            limits=limits,
        )
    except (ValueError, FetchError) as exc:
        parser.exit(2, f"error: {exc}\n")
    print(json.dumps({
        "symbol": report["symbol"],
        "output_directory": report["output_directory"],
        "status": report["status"],
        "cursor": report["cursor"],
        "requests_used": report["requests_used"],
        "stop_reason": report["stop_reason"],
        "checkpoint": report["output_checkpoint"],
        "reference_large_deviation_threshold_pct": report["reference_large_deviation_threshold_pct"],
        "reference_deviation_large_buckets": report["reference_deviation_large_buckets"],
        "aggregation_validation": report["aggregation_validation"],
    }, indent=2))
    return 0 if report["status"] in {"COMPLETE", "COMPLETE_WITH_ABSENCES"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
