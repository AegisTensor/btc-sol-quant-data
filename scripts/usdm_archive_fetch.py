"""Bounded, resumable USD-M archive transport and offline pilot runner.

The module is intentionally isolated from Spot and the trading engine. Importing
it performs no I/O. Network access occurs only when the CLI is explicitly run;
tests inject a simulated transport.
"""
from __future__ import annotations

import argparse
import hashlib
import io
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
    ArchiveError,
    ParsedCSV,
    SchemaMismatch,
    aggregate_ohlcv_1h,
    archive_key,
    deduplicate_metrics,
    normalize_timestamp,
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
CHECKPOINT_FILENAME = "usdm_archive_checkpoint.json"
REPORT_FILENAME = "usdm_archive_pilot_report.json"
PRICE_FAMILIES = ("klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines")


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
    """A response exceeded its configured byte cap."""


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
    """Build the deterministic 16-object BTCUSDT pilot for one closed month."""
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
            raise PayloadTooLarge(f"HTTP response exceeds {max_bytes} bytes")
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
                    raise PayloadTooLarge(f"Content-Length exceeds {max_bytes} bytes")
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


def _plan_identity(plan: Sequence[ObjectSpec]) -> str:
    canonical = json.dumps([item.as_json() for item in plan], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _new_checkpoint(plan: Sequence[ObjectSpec], plan_id: str) -> dict[str, Any]:
    return {
        "schema_version": 1,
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
        raise _SchemaFailure(str(exc)) from exc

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
    }
    return record, parsed


class _ChecksumMismatch(FetchError):
    def __init__(self, expected: str, observed: str) -> None:
        self.expected = expected
        self.observed = observed
        super().__init__("ZIP SHA-256 does not match .CHECKSUM")


class _SchemaFailure(FetchError):
    pass


class _DuplicateConflict(FetchError):
    pass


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
    checksum_response = client.get(spec.checksum_url, max_bytes=CHECKSUM_MAX_BYTES)
    if checksum_response.status == 404:
        return ({
            "status": "ABSENT_CONFIRMED",
            "reason": "CHECKSUM_SIDECAR_404",
            "http_status": 404,
            "symbol": spec.symbol,
            "dataset": spec.dataset,
            "interval": spec.interval,
            "period_start": spec.when.isoformat(),
            "object_key": spec.key,
        }, None)
    if checksum_response.status == 429 or 500 <= checksum_response.status <= 599:
        raise RetryableStop(f"checksum GET returned HTTP {checksum_response.status}")
    if checksum_response.status in (403, 451):
        raise HostStop(f"archive host refused access: HTTP {checksum_response.status}")
    if checksum_response.status != 200:
        raise TransportFailure(f"checksum GET returned HTTP {checksum_response.status}")

    try:
        expected = parse_checksum(checksum_response.body, spec.filename)
    except (ArchiveError, UnicodeDecodeError) as exc:
        raise _SchemaFailure(f"invalid checksum sidecar: {exc}") from exc

    zip_response = client.get(spec.url, max_bytes=limits.max_zip_bytes)
    if zip_response.status == 404:
        return ({
            "status": "ABSENT_CONFIRMED",
            "reason": "ZIP_OBJECT_404",
            "http_status": 404,
            "symbol": spec.symbol,
            "dataset": spec.dataset,
            "interval": spec.interval,
            "period_start": spec.when.isoformat(),
            "object_key": spec.key,
            "checksum_expected_sha256": expected,
        }, None)
    if zip_response.status == 429 or 500 <= zip_response.status <= 599:
        raise RetryableStop(f"ZIP GET returned HTTP {zip_response.status}")
    if zip_response.status in (403, 451):
        raise HostStop(f"archive host refused access: HTTP {zip_response.status}")
    if zip_response.status != 200:
        raise TransportFailure(f"ZIP GET returned HTTP {zip_response.status}")
    if len(zip_response.body) > limits.max_zip_bytes:
        raise PayloadTooLarge("ZIP exceeds configured download maximum")

    record, parsed = _parse_verified_zip(spec, zip_response.body, expected, limits)
    record["archive_path"] = store.write_bytes(_cache_relative_path(spec), zip_response.body)
    return record, parsed


def _compare_derived(
    source_rows: Sequence[Mapping[str, Any]],
    direct_rows: Sequence[Mapping[str, Any]],
    dataset: str,
    interval_ms: int,
) -> dict[str, Any]:
    derived, discarded = aggregate_ohlcv_1h(source_rows, interval_ms, dataset)
    if discarded:
        # Buckets discarded due to incomplete 1h source coverage are reported,
        # not silently treated as successful comparison.
        discarded_summary = [
            {
                "open_time": item["open_time"],
                "reason": item["reason"],
                "missing_open_times": list(item["missing_open_times"]),
            }
            for item in discarded[:100]
        ]
    else:
        discarded_summary = []

    fields = ["open", "high", "low", "close"]
    if dataset == "klines":
        fields.extend([
            "volume", "quote_asset_volume", "number_of_trades",
            "taker_buy_base_asset_volume", "taker_buy_quote_asset_volume",
        ])

    derived_map = {row["open_time"]: row for row in derived}
    direct_map = {
        normalize_timestamp(row["open_time"], "ms"): row for row in direct_rows
    }
    common = sorted(set(derived_map) & set(direct_map))
    mismatches = []
    for open_time in common:
        lhs = derived_map[open_time]
        rhs = direct_map[open_time]
        for field in fields:
            left = int(lhs[field]) if field == "number_of_trades" else lhs[field]
            right = int(rhs[field]) if field == "number_of_trades" else _decimal_from_text(rhs[field])
            if left != right:
                mismatches.append({
                    "open_time": open_time,
                    "field": field,
                    "derived": str(left),
                    "direct": str(right),
                })
                if len(mismatches) >= 100:
                    break
        if len(mismatches) >= 100:
            break

    status = "PASS" if common and not mismatches and not discarded else (
        "MISMATCH" if mismatches else "INSUFFICIENT_OVERLAP"
    )
    return {
        "dataset": dataset,
        "interval": "4h" if interval_ms == 4 * 3_600_000 else "1d",
        "status": status,
        "matched_buckets": len(common),
        "derived_bucket_count": len(derived),
        "direct_bucket_count": len(direct_map),
        "derived_only_count": len(set(derived_map) - set(direct_map)),
        "direct_only_count": len(set(direct_map) - set(derived_map)),
        "discarded_incomplete_bucket_count": len(discarded),
        "discarded_incomplete_buckets_preview": discarded_summary,
        "mismatches_preview": mismatches,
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
) -> list[dict[str, Any]]:
    reports: list[dict[str, Any]] = []
    for dataset in PRICE_FAMILIES:
        source_spec = next((
            item for item in plan
            if item.dataset == dataset and item.interval == "1h" and item.role == "primary_1h"
        ), None)
        if source_spec is None:
            continue
        source = parsed_by_key.get(source_spec.key)
        if source is None:
            reports.append({"dataset": dataset, "status": "MISSING_PRIMARY_1H"})
            continue
        for interval, milliseconds in (("4h", 4 * 3_600_000), ("1d", 24 * 3_600_000)):
            direct_spec = next((
                item for item in plan
                if item.dataset == dataset and item.interval == interval
                and item.role == f"direct_validation_{interval}"
            ), None)
            if direct_spec is None:
                continue
            direct = parsed_by_key.get(direct_spec.key)
            if direct is None:
                reports.append({
                    "dataset": dataset, "interval": interval, "status": "MISSING_DIRECT_SAMPLE"
                })
                continue
            reports.append(_compare_derived(
                source.rows, direct.rows, dataset, milliseconds
            ))
    return reports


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
    effective_limits = limits or FetchLimits()
    effective_plan = tuple(plan) if plan is not None else build_pilot_plan(month, symbol=symbol)
    if not effective_plan:
        raise PlanError("pilot plan is empty")
    for item in effective_plan:
        if item.symbol not in ALLOWED_SYMBOLS:
            raise SecurityError(f"unsupported symbol in plan: {item.symbol}")
        if not is_allowed_archive_url(item.url) or not is_allowed_archive_url(item.checksum_url):
            raise SecurityError("pilot plan generated a non-official URL")
    estimate = pilot_budget_estimate(effective_plan, effective_limits)

    store = OutputStore(output_dir)
    plan_id = _plan_identity(effective_plan)
    if store.checkpoint_path.exists():
        checkpoint = store.read_json(CHECKPOINT_FILENAME)
        if checkpoint.get("schema_version") != 1 or checkpoint.get("plan_id_sha256") != plan_id:
            raise PlanError("checkpoint schema or pilot plan does not match this run")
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
            "VERIFIED", "ABSENT_CONFIRMED"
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
                    "object_key": spec.key,
                }
                raise HostStop(f"schema/archive validation failed at {spec.key}") from exc

            objects[cursor] = record
            if record.get("status") == "VERIFIED":
                assert parsed is not None
                parsed_by_key[spec.key] = parsed
                record["archive_path"] = record.get("archive_path")
            # A 404 is a verified absence result, not a gap silently converted to zero.
            if record.get("status") not in {"VERIFIED", "ABSENT_CONFIRMED"}:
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

    aggregation = _build_aggregation_report(effective_plan, parsed_by_key)
    report = {
        "schema_version": 1,
        "pilot_type": "usdm_public_archive_offline_validation",
        "status": state,
        "stop_reason": stop_reason,
        "pilot_month": next(
            (item.when.strftime("%Y-%m") for item in effective_plan), None
        ),
        "symbol": effective_plan[0].symbol,
        "budget_estimate": estimate,
        "requests_used": budget.request_count,
        "cursor": cursor,
        "objects": objects,
        "aggregation_validation": aggregation,
        "output_checkpoint": CHECKPOINT_FILENAME,
        "generated_at_utc": _utc_now(wall_clock).isoformat(),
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
    parser.add_argument("--pilot", action="store_true", help="run/resume the BTCUSDT pilot")
    parser.add_argument("--month", type=_parse_month, help="closed UTC month in YYYY-MM (default: previous month)")
    parser.add_argument("--output-dir", required=True, help="all ZIP caches, report and checkpoint stay here")
    parser.add_argument("--max-requests", type=int, default=MAX_REQUESTS_HARD_CAP)
    parser.add_argument("--deadline-seconds", type=float, default=MAX_DEADLINE_HARD_CAP_SECONDS)
    parser.add_argument("--timeout-seconds", type=float, default=MAX_TIMEOUT_HARD_CAP_SECONDS)
    parser.add_argument("--max-zip-bytes", type=int, default=MAX_ZIP_HARD_CAP_BYTES)
    args = parser.parse_args(argv)
    if not args.pilot:
        parser.error("only --pilot is implemented in this implementation step")
    try:
        limits = FetchLimits(
            max_requests=args.max_requests,
            deadline_seconds=args.deadline_seconds,
            timeout_seconds=args.timeout_seconds,
            max_zip_bytes=args.max_zip_bytes,
        )
        report = run_pilot(
            args.output_dir,
            month=args.month,
            limits=limits,
        )
    except (ValueError, FetchError) as exc:
        parser.exit(2, f"error: {exc}\n")
    print(json.dumps({
        "status": report["status"],
        "cursor": report["cursor"],
        "requests_used": report["requests_used"],
        "stop_reason": report["stop_reason"],
        "checkpoint": report["output_checkpoint"],
        "aggregation_validation": report["aggregation_validation"],
    }, indent=2))
    return 0 if report["status"] == "COMPLETE" else 2


if __name__ == "__main__":
    raise SystemExit(main())
