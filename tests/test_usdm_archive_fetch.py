from __future__ import annotations

import hashlib
import io
import json
import sys
import tempfile
import threading
import unittest
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import usdm_archive_fetch as fetch


BASE_MS = 1793491200000
PILOT_MONTH = date(2026, 11, 1)


class FakeClock:
    def __init__(self):
        self.value = 0.0

    def __call__(self):
        return self.value

    def sleep(self, seconds):
        self.value += seconds


class FakeTransport:
    def __init__(self, routes):
        self.routes = dict(routes)
        self.calls = []
        self.lock = threading.Lock()

    def get(self, url, *, headers, timeout, max_bytes):
        with self.lock:
            self.calls.append({
                "url": url,
                "headers": dict(headers),
                "timeout": timeout,
                "max_bytes": max_bytes,
            })
        response = self.routes[url]
        if isinstance(response, BaseException):
            raise response
        if callable(response):
            response = response(url, headers, timeout, max_bytes)
        return response


def make_zip(csv_text: str, *, members=None) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        if members is None:
            archive.writestr("sample.csv", csv_text)
        else:
            for name, content in members:
                archive.writestr(name, content)
    return buffer.getvalue()


def csv_for(spec: fetch.ObjectSpec) -> str:
    if spec.dataset in fetch.PRICE_FAMILIES:
        close_time = BASE_MS + 3_599_999
        return (
            f"{BASE_MS},100,101,99,100.5,10,{close_time},1000,7,4,400,0\n"
        )
    if spec.dataset == "metrics":
        return (
            "create_time,symbol,sum_open_interest,sum_open_interest_value,"
            "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
            "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
            "2026-11-01 00:00:00,BTCUSDT,1,2,3,4,5,6\n"
        )
    return (
        "calc_time,funding_interval_hours,last_funding_rate\n"
        "1793491200000,8,0.00010000\n"
    )


def routes_for(spec: fetch.ObjectSpec, *, zip_payload=None, csv_text=None):
    if zip_payload is None:
        zip_payload = make_zip(csv_text if csv_text is not None else csv_for(spec))
    digest = hashlib.sha256(zip_payload).hexdigest()
    sidecar = f"{digest}  {spec.filename}\n".encode("ascii")
    return {
        spec.checksum_url: fetch.HTTPResponse(200, {}, sidecar),
        spec.url: fetch.HTTPResponse(200, {}, zip_payload),
    }


def one_spec(dataset="klines", *, interval="1h", role="source"):
    if dataset in fetch.PRICE_FAMILIES:
        return fetch.ObjectSpec("BTCUSDT", dataset, "monthly", PILOT_MONTH, interval, role)
    if dataset == "metrics":
        return fetch.ObjectSpec("BTCUSDT", "metrics", "daily", PILOT_MONTH, None, role)
    return fetch.ObjectSpec("BTCUSDT", "fundingRate", "monthly", PILOT_MONTH, None, role)


def limits(**overrides):
    values = {
        "max_requests": 300,
        "deadline_seconds": 5400,
        "request_interval_seconds": 1,
        "timeout_seconds": 10,
    }
    values.update(overrides)
    return fetch.FetchLimits(**values)


class PilotPlanningTests(unittest.TestCase):
    def test_pilot_has_five_source_series_three_metrics_days_and_eight_direct_samples(self):
        plan = fetch.build_pilot_plan(PILOT_MONTH, as_of=date(2026, 12, 18))
        self.assertEqual(len(plan), 16)
        self.assertEqual(
            sum(item.role == "primary_1h" for item in plan), 4
        )
        self.assertEqual(sum(item.dataset == "fundingRate" for item in plan), 1)
        self.assertEqual(sum(item.dataset == "metrics" for item in plan), 3)
        self.assertEqual(
            sum(item.role == "direct_validation_4h" for item in plan), 4
        )
        self.assertEqual(
            sum(item.role == "direct_validation_1d" for item in plan), 4
        )
        self.assertEqual({item.symbol for item in plan}, {"BTCUSDT"})

    def test_default_month_is_previous_completed_utc_month(self):
        self.assertEqual(
            fetch.previous_complete_month(date(2026, 12, 18)),
            date(2026, 11, 1),
        )
        self.assertEqual(
            fetch.previous_complete_month(date(2027, 1, 1)),
            date(2026, 12, 1),
        )

    def test_pilot_budget_includes_two_gets_and_redirect_allowance_per_object(self):
        plan = fetch.build_pilot_plan(PILOT_MONTH, as_of=date(2026, 12, 18))
        estimate = fetch.pilot_budget_estimate(plan, limits())
        self.assertEqual(estimate["object_count"], 16)
        self.assertEqual(estimate["checksum_and_zip_requests_without_redirects"], 32)
        self.assertEqual(estimate["worst_case_requests_including_redirects"], 192)

    def test_pilot_aborts_before_io_if_worst_case_request_budget_is_too_small(self):
        plan = fetch.build_pilot_plan(PILOT_MONTH, as_of=date(2026, 12, 18))
        transport = FakeTransport({})
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "not-created"
            with self.assertRaises(fetch.BudgetExceeded):
                fetch.run_pilot(
                    output, plan=plan, transport=transport,
                    limits=limits(max_requests=191),
                    wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
                )
            self.assertEqual(transport.calls, [])
            self.assertFalse(output.exists())

    def test_pilot_rejects_current_month_and_unapproved_symbol(self):
        with self.assertRaises(ValueError):
            fetch.build_pilot_plan(date(2026, 12, 1), as_of=date(2026, 12, 18))
        with self.assertRaises(ValueError):
            fetch.build_pilot_plan(PILOT_MONTH, symbol="DAMDUSDT", as_of=date(2026, 12, 18))


class TransportSecurityTests(unittest.TestCase):
    def test_only_exact_https_archive_host_is_allowed(self):
        self.assertTrue(fetch.is_allowed_archive_url("https://data.binance.vision/a.zip"))
        for url in (
            "http://data.binance.vision/a.zip",
            "https://s3.amazonaws.com/a.zip",
            "https://data.binance.vision.evil.example/a.zip",
            "https://sub.data.binance.vision/a.zip",
            "https://user@data.binance.vision/a.zip",
            "https://data.binance.vision:444/a.zip",
        ):
            self.assertFalse(fetch.is_allowed_archive_url(url))

    def test_spec_rejects_symbols_outside_core_allowlist(self):
        for symbol in ("DAMDUSDT", "LITUSDT", "BNBUSDT", "BTC/USDT"):
            spec = fetch.ObjectSpec(symbol, "klines", "monthly", PILOT_MONTH, "1h")
            with self.assertRaises(ValueError):
                _ = spec.url

    def test_client_rejects_external_url_before_transport(self):
        transport = FakeTransport({})
        clock = FakeClock()
        budget = fetch.RequestBudget(limits(), clock=clock, sleeper=clock.sleep)
        client = fetch.ArchiveHTTPClient(transport, limits(), budget)
        with self.assertRaises(fetch.SecurityError):
            client.get("https://example.org/steal.zip", max_bytes=100)
        self.assertEqual(transport.calls, [])
        self.assertEqual(budget.request_count, 0)

    def test_internal_redirect_is_followed_and_each_hop_counts_and_pauses(self):
        start = "https://data.binance.vision/archive/file.zip.CHECKSUM"
        redirected = "https://data.binance.vision/archive/redirected.CHECKSUM"
        transport = FakeTransport({
            start: fetch.HTTPResponse(302, {"Location": "/archive/redirected.CHECKSUM"}, b""),
            redirected: fetch.HTTPResponse(200, {}, b"abc"),
        })
        clock = FakeClock()
        configured = limits()
        budget = fetch.RequestBudget(configured, clock=clock, sleeper=clock.sleep)
        client = fetch.ArchiveHTTPClient(transport, configured, budget)
        response = client.get(start, max_bytes=100)
        self.assertEqual(response.status, 200)
        self.assertEqual(response.body, b"abc")
        self.assertEqual(budget.request_count, 2)
        self.assertEqual(clock.value, 1.0)
        self.assertEqual(len(transport.calls), 2)
        for call in transport.calls:
            self.assertEqual(call["headers"]["User-Agent"], fetch.USER_AGENT)
            self.assertEqual(call["timeout"], 10)

    def test_external_redirect_is_rejected_without_requesting_destination(self):
        start = "https://data.binance.vision/file.zip"
        transport = FakeTransport({
            start: fetch.HTTPResponse(302, {"Location": "https://evil.example/file.zip"}, b""),
        })
        configured = limits()
        clock = FakeClock()
        budget = fetch.RequestBudget(configured, clock=clock, sleeper=clock.sleep)
        client = fetch.ArchiveHTTPClient(transport, configured, budget)
        with self.assertRaises(fetch.SecurityError):
            client.get(start, max_bytes=100)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(budget.request_count, 1)
        self.assertEqual(transport.calls[0]["url"], start)

    def test_stdlib_transport_explicitly_disables_environment_proxies(self):
        transport = fetch.UrllibTransport()
        self.assertIsInstance(transport._proxy_handler, urllib.request.ProxyHandler)
        self.assertEqual(transport._proxy_handler.proxies, {})
        # build_opener omits the empty handler from its dispatch list, which
        # also confirms that no environment-derived proxy route was installed.
        self.assertFalse(
            any(isinstance(handler, urllib.request.ProxyHandler)
                for handler in transport._opener.handlers)
        )

    def test_limits_cannot_be_configured_above_hard_caps_or_faster_than_one_per_second(self):
        for kwargs in (
            {"max_requests": 4501},
            {"deadline_seconds": 5401},
            {"timeout_seconds": 10.1},
            {"max_zip_bytes": 20 * 1024 * 1024 + 1},
            {"request_interval_seconds": 0.99},
        ):
            with self.assertRaises(ValueError):
                fetch.FetchLimits(**kwargs)


class ArchiveObjectTests(unittest.TestCase):
    def run_one(self, spec, routes, *, configured=None, wall_time=None):
        fake = FakeTransport(routes)
        clock = FakeClock()
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp,
                transport=fake,
                plan=(spec,),
                limits=configured or limits(max_requests=12),
                monotonic_clock=clock,
                sleeper=clock.sleep,
                wall_clock=wall_time or (lambda: datetime(2026, 12, 18, tzinfo=timezone.utc)),
            )
            checkpoint = json.loads(
                (Path(temp) / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
            )
            return report, checkpoint, fake.calls, Path(temp)

    def test_verified_archive_is_cached_and_checkpoint_cursor_advances(self):
        spec = one_spec("klines")
        fake = FakeTransport(routes_for(spec))
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)
            report = fetch.run_pilot(
                temp,
                transport=fake,
                plan=(spec,),
                limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
            checkpoint = json.loads(
                (output / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
            )
            self.assertEqual(report["status"], "COMPLETE")
            self.assertEqual(report["objects"][0]["status"], "VERIFIED")
            self.assertEqual(checkpoint["cursor"], 1)
            self.assertEqual(len(fake.calls), 2)
            archive_path = output / report["objects"][0]["archive_path"]
            self.assertTrue(archive_path.is_file())
            self.assertTrue((output / fetch.REPORT_FILENAME).is_file())
            self.assertTrue(str(archive_path.resolve()).startswith(str(output.resolve())))

    def test_404_checksum_is_recorded_as_confirmed_absence(self):
        spec = one_spec()
        transport = FakeTransport({
            spec.checksum_url: fetch.HTTPResponse(404, {}, b""),
        })
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, transport=transport, plan=(spec,), limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(report["objects"][0]["status"], "ABSENT_CONFIRMED")
        self.assertEqual(report["cursor"], 1)
        self.assertEqual(len(transport.calls), 1)

    def test_404_zip_is_recorded_as_confirmed_absence(self):
        spec = one_spec()
        routes = routes_for(spec)
        routes[spec.url] = fetch.HTTPResponse(404, {}, b"")
        transport = FakeTransport(routes)
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, transport=transport, plan=(spec,), limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
        self.assertEqual(report["objects"][0]["status"], "ABSENT_CONFIRMED")
        self.assertEqual(report["cursor"], 1)
        self.assertEqual(len(transport.calls), 2)

    def test_bad_checksum_stops_with_checksum_mismatch_and_no_cursor_advance(self):
        spec = one_spec()
        payload = make_zip(csv_for(spec))
        digest = "0" * 64
        routes = {
            spec.checksum_url: fetch.HTTPResponse(
                200, {}, f"{digest}  {spec.filename}\n".encode("ascii")
            ),
            spec.url: fetch.HTTPResponse(200, {}, payload),
        }
        report, checkpoint, calls, _ = self.run_one(spec, routes)
        self.assertEqual(report["status"], "HALTED")
        self.assertEqual(report["objects"][0]["status"], "CHECKSUM_MISMATCH")
        self.assertEqual(checkpoint["cursor"], 0)
        self.assertEqual(len(calls), 2)

    def test_corrupt_zip_is_schema_mismatch(self):
        spec = one_spec()
        payload = b"not a zip archive"
        report, checkpoint, calls, _ = self.run_one(
            spec, routes_for(spec, zip_payload=payload)
        )
        self.assertEqual(report["objects"][0]["status"], "SCHEMA_MISMATCH")
        self.assertEqual(checkpoint["cursor"], 0)
        self.assertEqual(len(calls), 2)

    def test_zip_with_multiple_members_is_schema_mismatch(self):
        spec = one_spec()
        payload = make_zip("", members=(("one.csv", csv_for(spec)), ("two.csv", csv_for(spec))))
        report, _, _, _ = self.run_one(spec, routes_for(spec, zip_payload=payload))
        self.assertEqual(report["objects"][0]["status"], "SCHEMA_MISMATCH")
        self.assertIn("exactly one member", report["objects"][0]["reason"])

    def test_oversized_zip_download_is_blocked(self):
        spec = one_spec()
        payload = make_zip(csv_for(spec))
        configured = limits(max_requests=12, max_zip_bytes=len(payload) - 1)
        report, checkpoint, _, _ = self.run_one(
            spec, routes_for(spec, zip_payload=payload), configured=configured
        )
        self.assertEqual(report["objects"][0]["status"], "SCHEMA_MISMATCH")
        self.assertEqual(checkpoint["cursor"], 0)
        self.assertIn("exceeds", report["objects"][0]["reason"])

    def test_uncompressed_csv_size_limit_blocks_zip_bomb_like_member(self):
        spec = one_spec()
        expanded = "x" * 1000
        payload = make_zip("", members=(("sample.csv", expanded),))
        configured = limits(max_requests=12, max_csv_bytes=100)
        report, _, _, _ = self.run_one(
            spec, routes_for(spec, zip_payload=payload), configured=configured
        )
        self.assertEqual(report["objects"][0]["status"], "SCHEMA_MISMATCH")
        self.assertIn("uncompressed CSV exceeds", report["objects"][0]["reason"])

    def test_metrics_conflict_is_quarantined_and_cursor_does_not_advance(self):
        spec = one_spec("metrics", interval=None)
        csv_text = (
            "create_time,symbol,sum_open_interest,sum_open_interest_value,"
            "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
            "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
            "2026-11-01 00:00:00,BTCUSDT,1,2,3,4,5,6\n"
            "2026-11-01 00:00:00,BTCUSDT,99,2,3,4,5,6\n"
        )
        report, checkpoint, _, _ = self.run_one(
            spec, routes_for(spec, csv_text=csv_text)
        )
        self.assertEqual(report["objects"][0]["status"], "DUPLICATE_CONFLICT")
        self.assertEqual(checkpoint["cursor"], 0)

    def test_429_stops_and_persists_exponential_backoff_before_resume(self):
        spec = one_spec()
        now = [datetime(2026, 12, 18, tzinfo=timezone.utc)]
        transport = FakeTransport({
            spec.checksum_url: fetch.HTTPResponse(429, {"Retry-After": "1"}, b""),
        })
        with tempfile.TemporaryDirectory() as temp:
            first = fetch.run_pilot(
                temp, transport=transport, plan=(spec,), limits=limits(max_requests=12),
                wall_clock=lambda: now[0],
            )
            pending = first["objects"][0]
            self.assertEqual(first["status"], "HALTED")
            self.assertEqual(pending["status"], "PENDING")
            self.assertEqual(pending["retry_attempts"], 1)
            retry_time = datetime.fromisoformat(pending["next_retry_at_utc"])

            now[0] = retry_time - timedelta(seconds=1)
            premature_transport = FakeTransport(routes_for(spec))
            second = fetch.run_pilot(
                temp, transport=premature_transport, plan=(spec,), limits=limits(max_requests=12),
                wall_clock=lambda: now[0],
            )
            self.assertEqual(second["status"], "HALTED")
            self.assertEqual(premature_transport.calls, [])

            now[0] = retry_time + timedelta(seconds=1)
            resumed_transport = FakeTransport(routes_for(spec))
            third = fetch.run_pilot(
                temp, transport=resumed_transport, plan=(spec,), limits=limits(max_requests=12),
                wall_clock=lambda: now[0],
            )
            self.assertEqual(third["status"], "COMPLETE")
            self.assertEqual(third["objects"][0]["status"], "VERIFIED")
            self.assertEqual(len(resumed_transport.calls), 2)

    def test_resume_reuses_verified_first_object_and_retries_only_pending_cursor(self):
        first_spec = one_spec("klines")
        second_spec = one_spec("fundingRate", interval=None)
        plan = (first_spec, second_spec)
        routes = routes_for(first_spec)
        routes[second_spec.checksum_url] = fetch.RetryableStop("simulated timeout")
        now = [datetime(2026, 12, 18, tzinfo=timezone.utc)]
        with tempfile.TemporaryDirectory() as temp:
            first_transport = FakeTransport(routes)
            first = fetch.run_pilot(
                temp, transport=first_transport, plan=plan, limits=limits(max_requests=24),
                wall_clock=lambda: now[0],
            )
            self.assertEqual(first["cursor"], 1)
            self.assertEqual(first["objects"][0]["status"], "VERIFIED")
            self.assertEqual(first["objects"][1]["status"], "PENDING")

            retry_at = datetime.fromisoformat(first["objects"][1]["next_retry_at_utc"])
            now[0] = retry_at + timedelta(seconds=1)
            second_routes = routes_for(second_spec)
            second_transport = FakeTransport(second_routes)
            resumed = fetch.run_pilot(
                temp, transport=second_transport, plan=plan, limits=limits(max_requests=24),
                wall_clock=lambda: now[0],
            )
            self.assertEqual(resumed["status"], "COMPLETE")
            self.assertEqual(resumed["cursor"], 2)
            self.assertEqual(resumed["objects"][0]["status"], "VERIFIED")
            self.assertEqual(resumed["objects"][1]["status"], "VERIFIED")
            self.assertEqual(len(second_transport.calls), 2)
            self.assertTrue(all(call["url"] != first_spec.url for call in second_transport.calls))

    def test_checkpoint_plan_mismatch_is_rejected(self):
        spec = one_spec()
        with tempfile.TemporaryDirectory() as temp:
            store = fetch.OutputStore(temp)
            store.write_json(fetch.CHECKPOINT_FILENAME, {
                "schema_version": 1,
                "plan_id_sha256": "not-the-plan",
                "cursor": 0,
                "objects": [None],
            })
            with self.assertRaises(fetch.PlanError):
                fetch.run_pilot(
                    temp, transport=FakeTransport({}), plan=(spec,),
                    limits=limits(max_requests=12),
                )

    def test_output_path_escape_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            store = fetch.OutputStore(temp)
            with self.assertRaises(fetch.SecurityError):
                store.safe_path("../outside.json")


class RequestBudgetTests(unittest.TestCase):
    def test_budget_counts_redirects_and_refuses_request_over_limit(self):
        spec = one_spec()
        clock = FakeClock()
        configured = limits(max_requests=1)
        budget = fetch.RequestBudget(configured, clock=clock, sleeper=clock.sleep)
        transport = FakeTransport({
            spec.url: fetch.HTTPResponse(200, {}, b"one"),
        })
        client = fetch.ArchiveHTTPClient(transport, configured, budget)
        self.assertEqual(client.get(spec.url, max_bytes=100).body, b"one")
        with self.assertRaises(fetch.BudgetExceeded):
            client.get(spec.url, max_bytes=100)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(budget.request_count, 1)

    def test_host_stop_instruction_halts_before_any_http_request(self):
        spec = one_spec()
        transport = FakeTransport({})
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, transport=transport, plan=(spec,), limits=limits(max_requests=12),
                stop_requested=lambda: True,
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
        self.assertEqual(report["status"], "HALTED")
        self.assertEqual(report["stop_reason"], "operator/host stop instruction received")
        self.assertEqual(transport.calls, [])

    def test_host_stop_instruction_between_checksum_and_zip_prevents_next_request(self):
        spec = one_spec()
        transport = FakeTransport(routes_for(spec))
        stop_checks = {"count": 0}

        def stop_after_checksum():
            stop_checks["count"] += 1
            return stop_checks["count"] >= 3

        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp,
                transport=transport,
                plan=(spec,),
                limits=limits(max_requests=12),
                stop_requested=stop_after_checksum,
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
            checkpoint = json.loads(
                (Path(temp) / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
            )
        self.assertEqual(report["status"], "HALTED")
        self.assertEqual(checkpoint["cursor"], 0)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(transport.calls[0]["url"], spec.checksum_url)


if __name__ == "__main__":
    unittest.main()
