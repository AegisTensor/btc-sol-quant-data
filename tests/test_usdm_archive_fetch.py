from __future__ import annotations

import hashlib
import io
import json
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import usdm_archive_fetch as fetch
import usdm_archive_core as core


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



PILOT_ETH_MONTH = date(2021, 9, 1)


def _price_hourly_records(start_ms):
    records = []
    for hour in range(24):
        open_price = 100 + hour
        records.append({
            "open_time": start_ms + hour * 3_600_000,
            "open": str(open_price),
            "high": str(open_price + 2),
            "low": str(open_price - 1),
            "close": str(open_price + 1),
            "volume": "1",
            "close_time": start_ms + (hour + 1) * 3_600_000 - 1,
            "quote_asset_volume": "10",
            "number_of_trades": "2",
            "taker_buy_base_asset_volume": "0.5",
            "taker_buy_quote_asset_volume": "5",
            "ignore": "0",
        })
    return records


def _aggregate_price_records(hourly, interval_hours):
    aggregated = []
    for offset in range(0, len(hourly), interval_hours):
        group = hourly[offset:offset + interval_hours]
        if len(group) != interval_hours:
            continue
        aggregated.append({
            "open_time": group[0]["open_time"],
            "open": group[0]["open"],
            "high": str(max(Decimal(row["high"]) for row in group)),
            "low": str(min(Decimal(row["low"]) for row in group)),
            "close": group[-1]["close"],
            "volume": str(sum(Decimal(row["volume"]) for row in group)),
            "close_time": group[-1]["close_time"],
            "quote_asset_volume": str(sum(Decimal(row["quote_asset_volume"]) for row in group)),
            "number_of_trades": str(sum(int(row["number_of_trades"]) for row in group)),
            "taker_buy_base_asset_volume": str(sum(Decimal(row["taker_buy_base_asset_volume"]) for row in group)),
            "taker_buy_quote_asset_volume": str(sum(Decimal(row["taker_buy_quote_asset_volume"]) for row in group)),
            "ignore": "0",
        })
    return aggregated


def _price_records_csv(records):
    fields = (
        "open_time", "open", "high", "low", "close", "volume", "close_time",
        "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume", "ignore",
    )
    return "\n".join(",".join(str(row[field]) for field in fields) for row in records) + "\n"


def _csv_for_eth_pilot_object(spec, start_ms):
    if spec.dataset in fetch.PRICE_FAMILIES:
        hourly = _price_hourly_records(start_ms)
        if spec.interval == "1h":
            records = hourly
        elif spec.interval == "4h":
            records = _aggregate_price_records(hourly, 4)
        elif spec.interval == "1d":
            records = _aggregate_price_records(hourly, 24)
        else:
            raise AssertionError(f"unexpected price interval: {spec.interval}")
        return _price_records_csv(records)
    if spec.dataset == "fundingRate":
        return (
            "calc_time,funding_interval_hours,last_funding_rate\n"
            f"{start_ms},8,0.00010000\n"
        )
    raise AssertionError(f"unexpected non-missing fixture dataset: {spec.dataset}")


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
        self.assertEqual(limits().reference_tolerance_pct, 1.0)
        self.assertEqual(limits().archive_anomaly_threshold_pct, 2.0)
        with self.assertRaises(ValueError):
            fetch.FetchLimits(reference_tolerance_pct=2.0, archive_anomaly_threshold_pct=2.0)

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

    def test_unapproved_symbol_is_rejected_before_any_transport_request(self):
        transport = FakeTransport({})
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(ValueError, "unsupported USD-M symbol"):
                fetch.run_pilot(
                    temp, symbol="DAMDUSDT", transport=transport,
                    month=PILOT_MONTH, limits=limits(max_requests=300),
                )
            self.assertEqual(transport.calls, [])
            self.assertFalse((Path(temp) / "DAMDUSDT").exists())

    def test_cli_rejects_unapproved_symbol_during_argument_parsing(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "output"
            with self.assertRaises(SystemExit) as raised:
                fetch.main([
                    "--pilot", "--symbol", "DAMDUSDT",
                    "--output-dir", str(output),
                ])
            self.assertEqual(raised.exception.code, 2)
            self.assertFalse(output.exists())

    def test_checkpoint_copied_from_another_symbol_is_rejected(self):
        btc_plan = fetch.build_pilot_plan(
            PILOT_MONTH, symbol="BTCUSDT", as_of=date(2026, 12, 18)
        )
        eth_plan = fetch.build_pilot_plan(
            PILOT_MONTH, symbol="ETHUSDT", as_of=date(2026, 12, 18)
        )
        with tempfile.TemporaryDirectory() as temp:
            # Simulate a BTC checkpoint copied into ETH's symbol-scoped directory.
            store = fetch.OutputStore(Path(temp) / "ETHUSDT")
            store.write_json(fetch.CHECKPOINT_FILENAME, {
                "schema_version": 2,
                "symbol": "BTCUSDT",
                "plan_id_sha256": fetch._plan_identity(btc_plan, "BTCUSDT"),
                "cursor": 0,
                "objects": [None for _ in btc_plan],
            })
            transport = FakeTransport({})
            with self.assertRaisesRegex(fetch.PlanError, "symbol or pilot plan"):
                fetch.run_pilot(
                    temp, symbol="ETHUSDT", transport=transport, plan=eth_plan,
                    limits=limits(max_requests=300),
                )
            self.assertEqual(transport.calls, [])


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
            symbol_output = Path(temp) / spec.symbol
            checkpoint = json.loads(
                (symbol_output / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
            )
            return report, checkpoint, fake.calls, symbol_output

    def test_verified_archive_is_cached_and_checkpoint_cursor_advances(self):
        spec = one_spec("klines")
        fake = FakeTransport(routes_for(spec))
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "BTCUSDT"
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
            self.assertEqual(checkpoint["schema_version"], 2)
            self.assertEqual(checkpoint["symbol"], "BTCUSDT")
            self.assertEqual(output.name, "BTCUSDT")
            self.assertEqual(report["output_directory"], str(output.resolve()))
            self.assertEqual(len(fake.calls), 2)
            archive_path = output / report["objects"][0]["archive_path"]
            self.assertTrue(archive_path.is_file())
            self.assertTrue((output / fetch.REPORT_FILENAME).is_file())
            self.assertTrue(str(archive_path.resolve()).startswith(str(output.resolve())))

    def test_prelaunch_checksum_404_is_confirmed_and_does_not_stop(self):
        spec = fetch.ObjectSpec(
            "SOLUSDT", "klines", "monthly", date(2020, 8, 1), "1h", "primary_1h"
        )
        transport = FakeTransport({
            spec.checksum_url: fetch.HTTPResponse(404, {}, b""),
        })
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, symbol="SOLUSDT", transport=transport, plan=(spec,),
                limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
            checkpoint = json.loads(
                (Path(temp) / "SOLUSDT" / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
            )
        record = report["objects"][0]
        self.assertEqual(report["status"], "COMPLETE_WITH_ABSENCES")
        self.assertEqual(record["status"], "ABSENT_CONFIRMED")
        self.assertTrue(record["absence_expected_by_launch_date"])
        self.assertFalse(record["absence_blocks_pilot"])
        self.assertEqual(record["contract_launch_date"], "2020-09-14")
        self.assertEqual(record["contract_launch_date_source_type"], "non_official_market_history")
        self.assertFalse(record["contract_launch_date_source_official"])
        self.assertEqual(record["archive_period_end_date"], "2020-08-31")
        self.assertEqual(report["cursor"], 1)
        self.assertEqual(checkpoint["symbol"], "SOLUSDT")
        self.assertEqual(len(transport.calls), 1)

    def test_postlaunch_metrics_checksum_404_does_not_stop_and_is_grouped_in_report(self):
        spec = fetch.ObjectSpec(
            "ETHUSDT", "metrics", "daily", date(2021, 9, 27), None, "metrics_5m"
        )
        transport = FakeTransport({
            spec.checksum_url: fetch.HTTPResponse(404, {}, b""),
        })
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, symbol="ETHUSDT", transport=transport, plan=(spec,),
                limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2021, 10, 1, tzinfo=timezone.utc),
            )
        record = report["objects"][0]
        self.assertEqual(report["status"], "COMPLETE_WITH_ABSENCES")
        self.assertEqual(record["status"], "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE")
        self.assertEqual(record["reason"], "CHECKSUM_404_DATASET_NOT_YET_PUBLISHED_OR_UNAVAILABLE")
        self.assertFalse(record["absence_blocks_pilot"])
        self.assertEqual(record["contract_launch_date"], "2019-11-29")
        grouped = report["absences_by_symbol_and_dataset"]["ETHUSDT"]["metrics"]
        self.assertEqual(len(grouped), 1)
        self.assertEqual(grouped[0]["period_start"], "2021-09-27")
        self.assertEqual(len(transport.calls), 1)

    def test_resume_accepts_nonblocking_postlaunch_checksum_absence(self):
        spec = fetch.ObjectSpec(
            "ETHUSDT", "metrics", "daily", date(2021, 9, 27), None, "metrics_5m"
        )
        now = lambda: datetime(2021, 10, 1, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as temp:
            first_transport = FakeTransport({
                spec.checksum_url: fetch.HTTPResponse(404, {}, b""),
            })
            first = fetch.run_pilot(
                temp, symbol="ETHUSDT", transport=first_transport, plan=(spec,),
                limits=limits(max_requests=12), wall_clock=now,
            )
            self.assertEqual(first["status"], "COMPLETE_WITH_ABSENCES")
            second_transport = FakeTransport({})
            resumed = fetch.run_pilot(
                temp, symbol="ETHUSDT", transport=second_transport, plan=(spec,),
                limits=limits(max_requests=12), wall_clock=now,
            )
        self.assertEqual(resumed["status"], "COMPLETE_WITH_ABSENCES")
        self.assertEqual(resumed["cursor"], 1)
        self.assertEqual(
            resumed["objects"][0]["status"],
            "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE",
        )
        self.assertEqual(second_transport.calls, [])

    def test_zip_404_after_successful_checksum_is_inconsistent_and_halts(self):
        spec = one_spec()
        routes = routes_for(spec)
        routes[spec.url] = fetch.HTTPResponse(404, {}, b"")
        transport = FakeTransport(routes)
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, transport=transport, plan=(spec,), limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
        record = report["objects"][0]
        self.assertEqual(report["status"], "HALTED")
        self.assertEqual(record["status"], "ABSENCE_INCONSISTENT")
        self.assertEqual(record["absence_source"], "zip")
        self.assertTrue(record["absence_blocks_pilot"])
        self.assertEqual(report["cursor"], 0)
        self.assertEqual(len(transport.calls), 2)

    def test_eth_metrics_404_completes_with_absences_and_runs_4h_1d_validation(self):
        start_ms = int(datetime(2021, 9, 27, tzinfo=timezone.utc).timestamp() * 1000)
        base_plan = fetch.build_pilot_plan(
            PILOT_ETH_MONTH, symbol="ETHUSDT", as_of=date(2021, 10, 1)
        )
        metrics_index = 0
        adjusted_plan = []
        for spec in base_plan:
            if spec.dataset == "metrics":
                adjusted_plan.append(fetch.ObjectSpec(
                    spec.symbol, spec.dataset, spec.period,
                    date(2021, 9, 27 + metrics_index), spec.interval, spec.role,
                ))
                metrics_index += 1
            else:
                adjusted_plan.append(spec)
        plan = tuple(adjusted_plan)

        routes = {}
        for spec in plan:
            if spec.dataset == "metrics":
                routes[spec.checksum_url] = fetch.HTTPResponse(404, {}, b"")
            else:
                routes.update(routes_for(
                    spec,
                    csv_text=_csv_for_eth_pilot_object(spec, start_ms),
                ))
        transport = FakeTransport(routes)
        fake_clock = FakeClock()
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp, symbol="ETHUSDT", transport=transport, plan=plan,
                limits=limits(max_requests=300),
                monotonic_clock=fake_clock,
                sleeper=fake_clock.sleep,
                wall_clock=lambda: datetime(2021, 10, 1, tzinfo=timezone.utc),
            )

        self.assertEqual(report["status"], "COMPLETE_WITH_ABSENCES")
        self.assertEqual(report["cursor"], len(plan))
        metric_objects = [
            item for item in report["objects"] if item["dataset"] == "metrics"
        ]
        self.assertEqual(len(metric_objects), 3)
        self.assertTrue(all(
            item["status"] == "ABSENT_NOT_YET_PUBLISHED_OR_UNAVAILABLE"
            for item in metric_objects
        ))
        self.assertEqual(
            report["absences_by_symbol_and_dataset"]["ETHUSDT"]["metrics"][0]["period_start"],
            "2021-09-27",
        )
        validations = report["aggregation_validation"]
        expected = {
            (dataset, interval)
            for dataset in fetch.PRICE_FAMILIES
            for interval in ("4h", "1d")
        }
        observed = {(item["dataset"], item["interval"]) for item in validations}
        self.assertEqual(observed, expected)
        self.assertTrue(all(item["status"] == "PASS" for item in validations))
        self.assertEqual(
            len([call for call in transport.calls if call["url"].endswith(".CHECKSUM")]),
            16,
        )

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
        self.assertEqual(report["objects"][0]["status"], "OVERSIZE_BLOCKED")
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
        self.assertEqual(report["objects"][0]["status"], "OVERSIZE_BLOCKED")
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
            store = fetch.OutputStore(Path(temp) / "BTCUSDT")
            store.write_json(fetch.CHECKPOINT_FILENAME, {
                "schema_version": 2,
                "symbol": "BTCUSDT",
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


class ForensicFailureTests(unittest.TestCase):
    def _run_failure(self, spec, routes, *, configured=None):
        transport = FakeTransport(routes)
        temp = tempfile.mkdtemp(prefix="usdm-forensic-test-")
        self.addCleanup(shutil.rmtree, temp, ignore_errors=True)
        report = fetch.run_pilot(
            temp, transport=transport, plan=(spec,),
            limits=configured or limits(max_requests=12),
            wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
        )
        symbol_output = Path(temp) / spec.symbol
        checkpoint = json.loads(
            (symbol_output / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
        )
        return str(symbol_output), report, checkpoint

    def test_schema_mismatch_keeps_zip_and_records_header_columns_rows_and_exact_cause(self):
        spec = one_spec("klines")
        payload = make_zip("bad,header,with,four\n1,2,3,4\n")
        temp, report, checkpoint = self._run_failure(spec, routes_for(spec, zip_payload=payload))
        record = report["objects"][0]
        self.assertEqual(record["status"], "SCHEMA_MISMATCH")
        self.assertEqual(record["failure_class"], "SchemaMismatch")
        self.assertEqual(record["failure_message"], "kline header requires 12 columns, got 4")
        self.assertEqual(record["columns_detected"], 4)
        self.assertTrue(record["header_detected"])
        self.assertEqual(record["row_count_detected"], 1)
        self.assertEqual(record["first_rows_preview"], [["1", "2", "3", "4"]])
        self.assertTrue(record["failed_archive_path"].startswith("failed/"))
        failed_zip = Path(temp) / record["failed_archive_path"]
        self.assertTrue(failed_zip.is_file())
        self.assertEqual(failed_zip.read_bytes(), payload)
        checkpoint_record = checkpoint["objects"][0]
        self.assertEqual(checkpoint_record["failure_class"], record["failure_class"])
        self.assertEqual(checkpoint_record["failure_message"], record["failure_message"])
        self.assertEqual(checkpoint_record["forensics"], record["forensics"])
        self.assertIn("SchemaMismatch", report["stop_reason"])
        self.assertIn(record["failure_message"], report["stop_reason"])

    def test_checksum_mismatch_is_retained_with_forensic_preview(self):
        spec = one_spec("klines")
        payload = make_zip(csv_for(spec))
        routes = {
            spec.checksum_url: fetch.HTTPResponse(
                200, {}, f"{'0' * 64}  {spec.filename}\n".encode("ascii")
            ),
            spec.url: fetch.HTTPResponse(200, {}, payload),
        }
        temp, report, checkpoint = self._run_failure(spec, routes)
        record = report["objects"][0]
        self.assertEqual(record["status"], "CHECKSUM_MISMATCH")
        self.assertEqual(record["failure_class"], "_ChecksumMismatch")
        self.assertTrue((Path(temp) / record["failed_archive_path"]).is_file())
        self.assertEqual(record["row_count_detected"], 1)
        self.assertEqual(checkpoint["objects"][0]["failure_message"], record["failure_message"])

    def test_duplicate_conflict_is_retained_and_reports_both_rows(self):
        spec = one_spec("metrics", interval=None)
        csv_text = (
            "create_time,symbol,sum_open_interest,sum_open_interest_value,"
            "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
            "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
            "2026-11-01 00:00:00,BTCUSDT,1,2,3,4,5,6\n"
            "2026-11-01 00:00:00,BTCUSDT,99,2,3,4,5,6\n"
        )
        payload = make_zip(csv_text)
        temp, report, checkpoint = self._run_failure(spec, routes_for(spec, zip_payload=payload))
        record = report["objects"][0]
        self.assertEqual(record["status"], "DUPLICATE_CONFLICT")
        self.assertEqual(record["columns_detected"], 8)
        self.assertTrue(record["header_detected"])
        self.assertEqual(record["row_count_detected"], 2)
        self.assertEqual(len(record["first_rows_preview"]), 2)
        self.assertTrue((Path(temp) / record["failed_archive_path"]).is_file())
        self.assertEqual(checkpoint["objects"][0]["failure_class"], record["failure_class"])

    def test_corrupt_zip_and_size_failure_are_preserved_under_failed(self):
        spec = one_spec("klines")
        corrupt = b"not a zip"
        temp, report, _ = self._run_failure(spec, routes_for(spec, zip_payload=corrupt))
        record = report["objects"][0]
        self.assertEqual(record["status"], "SCHEMA_MISMATCH")
        self.assertTrue((Path(temp) / record["failed_archive_path"]).is_file())
        self.assertIsNone(record["columns_detected"])
        self.assertIn("BadZipFile", record["forensics"]["diagnostic_note"])

        oversized = make_zip(csv_for(spec))
        temp, report, _ = self._run_failure(
            spec,
            routes_for(spec, zip_payload=oversized),
            configured=limits(max_requests=12, max_zip_bytes=len(oversized) - 1),
        )
        record = report["objects"][0]
        self.assertEqual(record["status"], "OVERSIZE_BLOCKED")
        self.assertEqual(record["failure_class"], "PayloadTooLarge")
        self.assertTrue((Path(temp) / record["failed_archive_path"]).is_file())


class AggregationArbitrationTests(unittest.TestCase):
    def _hourly_rows(self, dataset, base, closes):
        rows = []
        for index, close in enumerate(closes):
            value = float(close)
            row = {
                "open_time": base + index * 3_600_000,
                "open": str(value),
                "high": str(value + 1),
                "low": str(value - 1),
                "close": str(value),
            }
            if dataset == "klines":
                row.update({
                    "volume": "1",
                    "quote_asset_volume": "10",
                    "number_of_trades": "2",
                    "taker_buy_base_asset_volume": "0.5",
                    "taker_buy_quote_asset_volume": "5",
                })
            rows.append(row)
        return rows

    def _direct_row(self, dataset, source_rows, *, close_shift=0, ohlc_scale=1.0):
        row = {
            "open_time": str(source_rows[0]["open_time"]),
            "open": str(float(source_rows[0]["open"]) * ohlc_scale),
            "high": str(max(float(item["high"]) for item in source_rows) * ohlc_scale),
            "low": str(min(float(item["low"]) for item in source_rows) * ohlc_scale),
            "close": str((float(source_rows[-1]["close"]) + close_shift) * ohlc_scale),
        }
        if dataset == "klines":
            row.update({
                "volume": str(sum(float(item["volume"]) for item in source_rows)),
                "quote_asset_volume": str(sum(float(item["quote_asset_volume"]) for item in source_rows)),
                "number_of_trades": str(sum(int(item["number_of_trades"]) for item in source_rows)),
                "taker_buy_base_asset_volume": str(sum(float(item["taker_buy_base_asset_volume"]) for item in source_rows)),
                "taker_buy_quote_asset_volume": str(sum(float(item["taker_buy_quote_asset_volume"]) for item in source_rows)),
            })
        return row

    def _fixture(
        self, *, mark_shift=5, index_shift=5, premium_shift=0.01,
        mark_scale=1.0, index_scale=1.0,
    ):
        base = int(datetime(2024, 6, 1, tzinfo=timezone.utc).timestamp() * 1000)
        plan = []
        parsed = {}
        for dataset, closes, shift in (
            ("klines", [99, 100, 101, 100], 0),
            ("markPriceKlines", [99, 100, 101, 100], mark_shift),
            ("indexPriceKlines", [99, 100, 101, 100], index_shift),
            ("premiumIndexKlines", [0.01, 0.011, 0.012, 0.013], premium_shift),
        ):
            source_spec = one_spec(dataset, interval="1h", role="primary_1h")
            direct_spec = one_spec(dataset, interval="4h", role="direct_validation_4h")
            source_spec = fetch.ObjectSpec(
                source_spec.symbol, source_spec.dataset, source_spec.period,
                date(2024, 6, 1), source_spec.interval, source_spec.role,
            )
            direct_spec = fetch.ObjectSpec(
                direct_spec.symbol, direct_spec.dataset, direct_spec.period,
                date(2024, 6, 1), direct_spec.interval, direct_spec.role,
            )
            source_rows = self._hourly_rows(dataset, base, closes)
            scale = mark_scale if dataset == "markPriceKlines" else (
                index_scale if dataset == "indexPriceKlines" else 1.0
            )
            direct_row = self._direct_row(
                dataset, source_rows, close_shift=shift, ohlc_scale=scale
            )
            plan.extend((source_spec, direct_spec))
            parsed[source_spec.key] = fetch.ParsedCSV(
                dataset, tuple(source_rows[0].keys()),
                tuple(source_rows), False, "BTCUSDT",
            )
            parsed[direct_spec.key] = fetch.ParsedCSV(
                dataset, tuple(direct_row.keys()), (direct_row,), False, "BTCUSDT",
            )
        return base, tuple(plan), parsed

    def test_missing_primary_1h_sources_are_reported_as_missing_source_not_errors(self):
        source_spec = fetch.ObjectSpec(
            "ETHUSDT", "klines", "monthly", PILOT_ETH_MONTH, "1h", "primary_1h"
        )
        plan = (source_spec,)
        report = fetch._build_aggregation_report(plan, {})
        klines = [item for item in report if item["dataset"] == "klines"]
        self.assertEqual(
            {(item["interval"], item["status"]) for item in klines},
            {("4h", "MISSING_SOURCE"), ("1d", "MISSING_SOURCE")},
        )
        self.assertTrue(all(
            item["reason"] == "PRIMARY_1H_ARCHIVE_ABSENT_OR_UNAVAILABLE"
            for item in klines
        ))

    def test_missing_direct_4h_or_1d_archive_is_reported_as_missing_direct_sample(self):
        source_spec = fetch.ObjectSpec(
            "ETHUSDT", "klines", "monthly", PILOT_ETH_MONTH, "1h", "primary_1h"
        )
        hourly = _price_hourly_records(
            int(datetime(2021, 9, 27, tzinfo=timezone.utc).timestamp() * 1000)
        )
        source = fetch.ParsedCSV(
            "klines", tuple(hourly[0].keys()), tuple(hourly), False, "ETHUSDT"
        )
        plan = (
            source_spec,
            fetch.ObjectSpec(
                "ETHUSDT", "klines", "monthly", PILOT_ETH_MONTH, "4h",
                "direct_validation_4h"
            ),
            fetch.ObjectSpec(
                "ETHUSDT", "klines", "monthly", PILOT_ETH_MONTH, "1d",
                "direct_validation_1d"
            ),
        )
        reports = fetch._build_aggregation_report(plan, {source_spec.key: source})
        klines = [item for item in reports if item["dataset"] == "klines"]
        self.assertEqual(
            {(item["interval"], item["status"]) for item in klines},
            {("4h", "MISSING_DIRECT_SAMPLE"), ("1d", "MISSING_DIRECT_SAMPLE")},
        )

    def test_mark_and_index_direct_anomalies_are_arbitrated_against_contract_klines(self):
        base, plan, parsed = self._fixture(mark_shift=5, index_shift=5, premium_shift=0.01)
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        index = next(item for item in reports if item["dataset"] == "indexPriceKlines" and item["interval"] == "4h")
        premium = next(item for item in reports if item["dataset"] == "premiumIndexKlines" and item["interval"] == "4h")
        self.assertEqual(mark["status"], "PASS_WITH_FLAGS")
        self.assertEqual(index["status"], "PASS_WITH_FLAGS")
        self.assertEqual(mark["bucket_results"][0]["bucket_status"], "PASS_WITH_ARCHIVE_ANOMALY")
        self.assertEqual(mark["bucket_results"][0]["klines_ohlc"]["close"], "100.0")
        self.assertEqual(mark["bucket_results"][0]["derived_deviation_pct"], "0")
        self.assertEqual(mark["bucket_results"][0]["direct_deviation_pct"], "5")
        self.assertEqual(mark["bucket_results"][0]["open_time_ms"], base)
        self.assertEqual(mark["reference_tolerance_pct"], 1.0)
        self.assertEqual(mark["archive_anomaly_threshold_pct"], 2.0)
        self.assertEqual(premium["status"], "PASS_WITH_FLAGS")
        self.assertEqual(premium["bucket_results"][0]["bucket_status"], "ANOMALY_FLAGGED")

    def test_identical_derived_and_direct_mark_index_buckets_note_reference_deviation(self):
        scenarios = (
            (
                "XRP 2022-03-31 markPriceKlines",
                datetime(2022, 3, 31, tzinfo=timezone.utc),
                "markPriceKlines",
                Decimal("1.0181"),
                1.81,
            ),
            (
                "XRP 2022-03-31 indexPriceKlines",
                datetime(2022, 3, 31, tzinfo=timezone.utc),
                "indexPriceKlines",
                Decimal("1.0181"),
                1.81,
            ),
            (
                "ETH 2026-11-08 indexPriceKlines",
                datetime(2026, 11, 8, tzinfo=timezone.utc),
                "indexPriceKlines",
                Decimal("1.0135"),
                1.35,
            ),
        )
        for scenario, start, dataset, multiplier, expected_deviation in scenarios:
            base = int(start.timestamp() * 1000)
            closes = [100 + (index % 7) for index in range(24)]
            klines_rows = self._hourly_rows("klines", base, closes)
            source_rows = self._hourly_rows(dataset, base, closes)
            for row in source_rows:
                for field in ("open", "high", "low", "close"):
                    row[field] = str(Decimal(row[field]) * multiplier)

            for interval_ms in (4 * 3_600_000, 24 * 3_600_000):
                with self.subTest(scenario=scenario, interval_ms=interval_ms):
                    direct_rows, _ = fetch.aggregate_ohlcv_1h(
                        source_rows, interval_ms, dataset
                    )
                    comparison = fetch._compare_derived(
                        source_rows,
                        direct_rows,
                        dataset,
                        interval_ms,
                        klines_rows=klines_rows,
                    )
                    self.assertEqual(comparison["status"], "PASS")
                    self.assertTrue(comparison["bucket_results"])
                    for bucket in comparison["bucket_results"]:
                        self.assertEqual(bucket["bucket_status"], "PASS")
                        self.assertEqual(bucket["different_fields"], [])
                        self.assertAlmostEqual(
                            float(bucket["reference_deviation_pct"]),
                            expected_deviation,
                            places=5,
                        )
                        self.assertIn(
                            "REFERENCE_DEVIATION_NOTED",
                            bucket["reference_deviation_flags"],
                        )
                        self.assertNotIn(
                            "REFERENCE_DEVIATION_LARGE",
                            bucket["reference_deviation_flags"],
                        )

    def test_large_identical_reference_deviation_is_listed_but_nonblocking(self):
        base = int(datetime(2026, 11, 8, tzinfo=timezone.utc).timestamp() * 1000)
        closes = [100, 101, 102, 100]
        klines_rows = self._hourly_rows("klines", base, closes)
        source_rows = self._hourly_rows("indexPriceKlines", base, closes)
        for row in source_rows:
            for field in ("open", "high", "low", "close"):
                row[field] = str(Decimal(row[field]) * Decimal("1.11"))
        direct_rows, _ = fetch.aggregate_ohlcv_1h(
            source_rows, 4 * 3_600_000, "indexPriceKlines"
        )

        comparison = fetch._compare_derived(
            source_rows,
            direct_rows,
            "indexPriceKlines",
            4 * 3_600_000,
            klines_rows=klines_rows,
        )
        self.assertEqual(comparison["reference_large_deviation_threshold_pct"], 10.0)
        self.assertEqual(comparison["status"], "PASS")
        self.assertEqual(len(comparison["reference_deviation_large_buckets"]), 1)
        bucket = comparison["bucket_results"][0]
        self.assertEqual(bucket["bucket_status"], "PASS")
        self.assertIn("REFERENCE_DEVIATION_NOTED", bucket["reference_deviation_flags"])
        self.assertIn("REFERENCE_DEVIATION_LARGE", bucket["reference_deviation_flags"])
        self.assertAlmostEqual(float(bucket["reference_deviation_pct"]), 11.0, places=5)

        custom_threshold = fetch._compare_derived(
            source_rows,
            direct_rows,
            "indexPriceKlines",
            4 * 3_600_000,
            klines_rows=klines_rows,
            reference_large_deviation_threshold_pct=12.0,
        )
        self.assertEqual(custom_threshold["reference_large_deviation_threshold_pct"], 12.0)
        self.assertEqual(custom_threshold["reference_deviation_large_buckets"], [])

    def test_differing_derived_and_direct_both_outside_reference_tolerance_remain_unresolved(self):
        base, plan, parsed = self._fixture(mark_shift=5, index_shift=5, premium_shift=0.01)
        mark_source = next(item for item in plan if item.dataset == "markPriceKlines" and item.interval == "1h")
        rows = list(parsed[mark_source.key].rows)
        for row in rows:
            row["close"] = "110"
            row["open"] = "110"
            row["high"] = "111"
            row["low"] = "109"
        parsed[mark_source.key] = fetch.ParsedCSV(
            "markPriceKlines", parsed[mark_source.key].columns,
            tuple(rows), False, "BTCUSDT",
        )
        direct_spec = next(
            item for item in plan
            if item.dataset == "markPriceKlines" and item.interval == "4h"
        )
        direct_rows = [dict(row) for row in parsed[direct_spec.key].rows]
        for row in direct_rows:
            for field in ("open", "high", "low", "close"):
                row[field] = str(Decimal(row[field]) * Decimal("1.01"))
        parsed[direct_spec.key] = fetch.ParsedCSV(
            "markPriceKlines", parsed[direct_spec.key].columns,
            tuple(direct_rows), False, "BTCUSDT",
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        bucket = mark["bucket_results"][0]
        self.assertEqual(mark["status"], "MISMATCH_UNRESOLVED")
        self.assertTrue(bucket["different_fields"])
        self.assertGreater(float(bucket["derived_deviation_pct"]), 1.0)
        self.assertGreater(float(bucket["direct_deviation_pct"]), 1.0)

    def test_premium_is_unresolved_without_same_bucket_mark_or_index_anomaly(self):
        base, plan, parsed = self._fixture(mark_shift=0, index_shift=0, premium_shift=0.01)
        reports = fetch._build_aggregation_report(plan, parsed)
        premium = next(item for item in reports if item["dataset"] == "premiumIndexKlines" and item["interval"] == "4h")
        self.assertEqual(premium["status"], "PASS_WITH_FLAGS")
        self.assertEqual(premium["bucket_results"][0]["bucket_status"], "DIFFERENCE_UNARBITRATED")


    def test_identical_ohlc_values_are_pass(self):
        _, plan, parsed = self._fixture(
            mark_shift=0, index_shift=0, premium_shift=0,
            mark_scale=1.0, index_scale=1.0,
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        self.assertEqual(mark["bucket_results"][0]["bucket_status"], "PASS")
        self.assertEqual(mark["status"], "PASS")

    def test_direct_five_percent_outlier_is_flagged_without_blocking(self):
        _, plan, parsed = self._fixture(
            mark_shift=0, index_shift=0, premium_shift=0,
            mark_scale=1.0, index_scale=1.0,
        )
        direct_spec = next(
            item for item in plan
            if item.dataset == "markPriceKlines" and item.interval == "4h"
        )
        direct_row = dict(parsed[direct_spec.key].rows[0])
        # The close stays identical; only HIGH carries the archive's 5% deviation.
        direct_row["high"] = str(float(direct_row["high"]) * 1.05)
        parsed[direct_spec.key] = fetch.ParsedCSV(
            "markPriceKlines", parsed[direct_spec.key].columns,
            (direct_row,), False, "BTCUSDT",
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        bucket = mark["bucket_results"][0]
        self.assertEqual(bucket["bucket_status"], "PASS_WITH_ARCHIVE_ANOMALY")
        self.assertEqual(bucket["derived_deviation_pct"], "0")
        self.assertAlmostEqual(float(bucket["direct_deviation_pct"]), 5.0, places=6)
        self.assertEqual(bucket["direct_ohlc_deviation_pct"]["close"], "0")
        self.assertAlmostEqual(float(bucket["direct_ohlc_deviation_pct"]["high"]), 5.0, places=6)
        self.assertGreater(float(bucket["direct_deviation_pct"]), 2.0)
        self.assertEqual(mark["status"], "PASS_WITH_FLAGS")

    def test_direct_difference_within_reference_noise_is_nonblocking(self):
        _, plan, parsed = self._fixture(
            mark_shift=0, index_shift=0, premium_shift=0,
            mark_scale=1.0075, index_scale=1.0075,
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        bucket = mark["bucket_results"][0]
        self.assertEqual(bucket["bucket_status"], "DIFFERENCE_WITHIN_REFERENCE_NOISE")
        self.assertLessEqual(float(bucket["derived_deviation_pct"]), 1.0)
        self.assertLessEqual(float(bucket["direct_deviation_pct"]), 1.0)
        self.assertEqual(mark["status"], "PASS_WITH_FLAGS")

    def test_direct_between_tolerance_and_archive_threshold_is_ambiguous_nonblocking(self):
        _, plan, parsed = self._fixture(
            mark_shift=0, index_shift=0, premium_shift=0,
            mark_scale=1.015, index_scale=1.015,
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        bucket = mark["bucket_results"][0]
        self.assertEqual(bucket["bucket_status"], "AMBIGUOUS_DIRECT_DEVIATION")
        self.assertGreater(float(bucket["direct_deviation_pct"]), 1.0)
        self.assertLessEqual(float(bucket["direct_deviation_pct"]), 2.0)
        self.assertEqual(mark["status"], "PASS_WITH_FLAGS")

    def test_identical_derived_and_direct_reference_deviation_is_nonblocking(self):
        _, plan, parsed = self._fixture(
            mark_shift=0, index_shift=0, premium_shift=0,
            mark_scale=1.015, index_scale=1.0,
        )
        mark_source = next(
            item for item in plan
            if item.dataset == "markPriceKlines" and item.interval == "1h"
        )
        rows = list(parsed[mark_source.key].rows)
        for row in rows:
            for field in ("open", "high", "low", "close"):
                row[field] = str(float(row[field]) * 1.015)
        parsed[mark_source.key] = fetch.ParsedCSV(
            "markPriceKlines", parsed[mark_source.key].columns,
            tuple(rows), False, "BTCUSDT",
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        bucket = mark["bucket_results"][0]
        self.assertEqual(bucket["different_fields"], [])
        self.assertEqual(bucket["bucket_status"], "PASS")
        self.assertGreater(float(bucket["reference_deviation_pct"]), 1.0)
        self.assertIn("REFERENCE_DEVIATION_NOTED", bucket["reference_deviation_flags"])
        self.assertEqual(mark["status"], "PASS")

    def test_premium_cross_flag_requires_same_bucket_mark_or_index_archive_anomaly(self):
        _, plan, parsed = self._fixture(
            mark_shift=0, index_shift=0, premium_shift=0.01,
            mark_scale=1.05, index_scale=1.0,
        )
        reports = fetch._build_aggregation_report(plan, parsed)
        mark = next(item for item in reports if item["dataset"] == "markPriceKlines" and item["interval"] == "4h")
        premium = next(item for item in reports if item["dataset"] == "premiumIndexKlines" and item["interval"] == "4h")
        self.assertEqual(mark["bucket_results"][0]["bucket_status"], "PASS_WITH_ARCHIVE_ANOMALY")
        self.assertEqual(premium["bucket_results"][0]["bucket_status"], "ANOMALY_FLAGGED")
        self.assertEqual(premium["status"], "PASS_WITH_FLAGS")

    def test_missing_1h_hour_marks_bucket_incomplete_and_never_uses_direct_value(self):
        base = int(datetime(2020, 12, 1, 20, tzinfo=timezone.utc).timestamp() * 1000)
        source = self._hourly_rows("premiumIndexKlines", base, [0.01, 0.011, 0.012])
        direct = [{
            "open_time": str(base), "open": "0.01", "high": "0.02",
            "low": "0.005", "close": "9.99",
        }]
        report = fetch._compare_derived(
            source, direct, "premiumIndexKlines", 4 * 3_600_000,
            archive_anomaly_buckets=set(),
        )
        self.assertEqual(report["status"], "INCOMPLETE")
        bucket = report["bucket_results"][0]
        self.assertEqual(bucket["bucket_status"], "INCOMPLETE")
        self.assertTrue(bucket["direct_ignored"])
        self.assertEqual(len(report["known_gaps"]), 1)
        gap = report["known_gaps"][0]
        self.assertEqual(gap["dataset"], "premiumIndexKlines")
        self.assertEqual(gap["missing_open_times_utc"], ["2020-12-01T23:00:00Z"])
        self.assertEqual(gap["reason"], "MISSING_1H_SOURCE_CANDLES")




def metrics_null_fixture_2022_03_01():
    header = ",".join(core.METRICS_COLUMNS)
    rows = []
    start = datetime(2022, 3, 1, tzinfo=timezone.utc)
    for index in range(288):
        timestamp = start + timedelta(minutes=5 * index)
        rows.append(",".join([
            timestamp.strftime("%Y-%m-%d %H:%M:%S"),
            "BTCUSDT",
            "123.4500",
            "456789.1200",
            '""',
            '""',
            "1.2500",
            '""',
        ]))
    return header + "\n" + "\n".join(rows) + "\n"


class MetricsAvailabilityReportTests(unittest.TestCase):
    def test_metrics_archive_profile_and_manifest_record_empty_columns(self):
        spec = fetch.ObjectSpec(
            "BTCUSDT", "metrics", "daily", date(2022, 3, 1), None, "metrics_5m"
        )
        payload = make_zip(metrics_null_fixture_2022_03_01())
        transport = FakeTransport(routes_for(spec, zip_payload=payload))
        with tempfile.TemporaryDirectory() as temp:
            report = fetch.run_pilot(
                temp,
                transport=transport,
                plan=(spec,),
                limits=limits(max_requests=12),
                wall_clock=lambda: datetime(2026, 12, 18, tzinfo=timezone.utc),
            )
            record = report["objects"][0]
            manifest_path = Path(temp) / "BTCUSDT" / fetch.MANIFEST_FILENAME
            self.assertTrue(manifest_path.is_file())
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(record["row_count"], 288)
        self.assertEqual(record["column_profile_row_count"], 288)
        self.assertEqual(record["column_fill_counts"]["count_toptrader_long_short_ratio"], 0)
        self.assertEqual(record["column_status"]["count_toptrader_long_short_ratio"], "EMPTY")
        self.assertEqual(record["column_availability"]["count_toptrader_long_short_ratio"], "UNAVAILABLE")
        self.assertEqual(
            manifest["metrics_column_availability"]["count_toptrader_long_short_ratio"]["availability"],
            "UNAVAILABLE",
        )
        self.assertIsNone(
            manifest["metrics_column_availability"]["count_toptrader_long_short_ratio"]["first_available_period"]
        )
        self.assertEqual(
            manifest["metrics_column_availability"]["sum_open_interest"]["first_available_period"],
            date(2022, 3, 1).isoformat(),
        )
        self.assertEqual(manifest["series"][0]["row_count"], 288)
        symbol_summary = report["symbol_summary_by_symbol"]["BTCUSDT"]
        self.assertEqual(len(symbol_summary["metrics_column_profiles"]), 1)
        self.assertEqual(
            symbol_summary["metrics_column_profiles"][0]["column_status"][
                "count_toptrader_long_short_ratio"
            ],
            "EMPTY",
        )
        self.assertTrue(symbol_summary["families"]["metrics"]["exists"])
        self.assertEqual(symbol_summary["contract_launch_date"], "2019-09-09")
        self.assertTrue(symbol_summary["contract_launch_date_source_official"])
        self.assertEqual(
            report["contract_launch_dates"]["SOLUSDT"]["official"], False
        )
        self.assertIn("launch dates are informational only", report["absence_policy"]["rule"])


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
                (Path(temp) / "BTCUSDT" / fetch.CHECKPOINT_FILENAME).read_text(encoding="utf-8")
            )
        self.assertEqual(report["status"], "HALTED")
        self.assertEqual(checkpoint["cursor"], 0)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(transport.calls[0]["url"], spec.checksum_url)


if __name__ == "__main__":
    unittest.main()
