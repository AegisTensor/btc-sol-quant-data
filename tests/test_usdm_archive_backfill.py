from __future__ import annotations

import hashlib
import io
import sys
import tempfile
import threading
import unittest
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import usdm_archive_backfill as backfill
import usdm_archive_fetch as fetch
import usdm_archive_core as core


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
                "url": url, "headers": dict(headers),
                "timeout": timeout, "max_bytes": max_bytes,
            })
        if url not in self.routes:
            raise AssertionError(f"unexpected request: {url}")
        response = self.routes[url]
        if isinstance(response, BaseException):
            raise response
        if callable(response):
            response = response(url, headers, timeout, max_bytes)
        return response


def make_zip(text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("sample.csv", text)
    return buffer.getvalue()


def kline_csv(start: datetime, count: int = 1) -> str:
    rows = []
    base = int(start.timestamp() * 1000)
    for i in range(count):
        stamp = base + i * 3_600_000
        price = 100 + i
        rows.append(",".join([
            str(stamp), str(price), str(price + 2), str(price - 1),
            str(price + 1), "1", str(stamp + 3_599_999),
            "10", "2", "0.5", "5", "0",
        ]))
    return "\n".join(rows) + "\n"


def add_routes(routes, spec, payload):
    digest = hashlib.sha256(payload).hexdigest()
    routes[spec.checksum_url] = fetch.HTTPResponse(
        200, {}, f"{digest}  {spec.filename}\n".encode("ascii")
    )
    routes[spec.url] = fetch.HTTPResponse(200, {}, payload)


def tiny_limits(max_requests=4500):
    return backfill.BackfillLimits(
        max_requests=max_requests,
        deadline_seconds=5400,
        request_interval_seconds=1,
        timeout_seconds=10,
    )


def fixed_clock(value):
    return lambda: value


class BackfillPlanTests(unittest.TestCase):
    def test_three_month_plan_is_deterministic_and_uses_middle_arbitration_sample(self):
        now = datetime(2023, 4, 15, 12, tzinfo=timezone.utc)
        plan, pending, sample = backfill.build_backfill_plan(
            "BTCUSDT", date(2023, 1, 1), date(2023, 3, 1), now
        )
        self.assertEqual(sample, date(2023, 2, 1))
        self.assertEqual(pending, [])
        primary_prices = [x for x in plan if x.dataset in backfill.PRICE_FAMILIES
                          and x.role == "primary_1h"]
        self.assertEqual(len(primary_prices), 12)
        self.assertTrue(all(x.interval == "1h" and x.period == "monthly" for x in primary_prices))
        metrics = [x for x in plan if x.dataset == "metrics"]
        self.assertEqual(len(metrics), 90)
        self.assertTrue(all(x.period == "daily" and x.interval is None for x in metrics))
        funding = [x for x in plan if x.dataset == "fundingRate"]
        self.assertEqual(len(funding), 3)
        direct = [x for x in plan if x.role.startswith("direct_validation_")]
        self.assertEqual(len(direct), 8)
        self.assertEqual({x.when for x in direct}, {date(2023, 2, 1)})
        self.assertEqual(len({x.key for x in plan}), len(plan))

    def test_current_month_uses_daily_price_and_never_future_dates(self):
        now = datetime(2026, 12, 20, 12, tzinfo=timezone.utc)
        plan, pending, _ = backfill.build_backfill_plan(
            "ETHUSDT", date(2026, 12, 1), date(2026, 12, 1), now
        )
        prices = [x for x in plan if x.dataset in backfill.PRICE_FAMILIES]
        self.assertTrue(prices)
        self.assertTrue(all(x.period == "daily" and x.interval == "1h" for x in prices))
        self.assertTrue(all(x.when.day <= 17 for x in prices))
        self.assertTrue(all(x.dataset == "metrics" or x.when.day <= 17 for x in plan))
        self.assertTrue(all(x.when <= date(2026, 12, 20) for x in plan))
        self.assertTrue(all(item["period_start"] <= "2026-12-20" for item in pending))

    def test_universe_and_archive_paths_are_restricted(self):
        with self.assertRaises(ValueError):
            fetch.ObjectSpec("LITUSDT", "klines", "monthly", date(2023, 1, 1), "1h").key
        spec = fetch.ObjectSpec("BTCUSDT", "klines", "monthly", date(2023, 1, 1), "1h")
        self.assertEqual(
            spec.key,
            "data/futures/um/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2023-01.zip",
        )


class BoundaryDiscoveryTests(unittest.TestCase):
    def test_galloping_binary_search_finds_monthly_klines_bounds(self):
        symbol = "BTCUSDT"
        present = {"2023-01", "2023-02", "2023-03"}
        routes = {}
        for label in ("2023-02", "2023-03", "2023-01", "2022-12"):
            month = date.fromisoformat(label + "-01")
            spec = fetch.ObjectSpec(symbol, "klines", "monthly", month, "1h", "boundary_probe")
            if label in present:
                digest = "a" * 64
                body = f"{digest}  {spec.filename}\n".encode()
                routes[spec.checksum_url] = fetch.HTTPResponse(200, {}, body)
            else:
                routes[spec.checksum_url] = fetch.HTTPResponse(404, {}, b"")
        clock = FakeClock()
        limits = tiny_limits(20).as_fetch_limits()
        budget = fetch.RequestBudget(limits, clock=clock, sleeper=clock.sleep)
        client = fetch.ArchiveHTTPClient(FakeTransport(routes), limits, budget)
        result = backfill.discover_klines_bounds(
            symbol, date(2023, 2, 1), date(2023, 3, 1), client,
            wall_clock=fixed_clock(datetime(2023, 4, 1, tzinfo=timezone.utc)),
        )
        self.assertEqual(result["first_available_month"], "2023-01")
        self.assertEqual(result["last_available_month"], "2023-03")
        self.assertEqual(result["first_confidence"], "EXACT_MONTHLY_BOUNDARY")
        self.assertEqual(result["granularity"], "monthly")


class MetricsNormalizationTests(unittest.TestCase):
    def _metrics_csv(self, date_text, rows):
        header = ",".join(core.METRICS_COLUMNS)
        return header + "\n" + "\n".join(
            ",".join([date_text, "BTCUSDT"] + list(values)) for values in rows
        ) + "\n"

    def test_exact_duplicate_rows_from_2020_12_are_collapsed(self):
        values = ["1", "2", "3", "4", "5", "6"]
        csv_text = self._metrics_csv("2020-12-01 00:00:00", [values, values])
        parsed, diagnostics = backfill._metrics_payload(csv_text.encode(), "BTCUSDT")
        self.assertEqual(diagnostics["row_count_before_dedup"], 2)
        self.assertEqual(diagnostics["row_count_after_dedup"], 1)
        self.assertEqual(diagnostics["duplicate_exact_count"], 1)
        self.assertEqual(len(parsed.rows), 1)

    def test_empty_columns_in_2022_become_null_and_profile_empty(self):
        values = ["1", "2", "", "", "5", ""]
        csv_text = self._metrics_csv("2022-03-01 00:00:00", [values])
        parsed, diagnostics = backfill._metrics_payload(csv_text.encode(), "BTCUSDT")
        self.assertIsNone(parsed.rows[0]["count_toptrader_long_short_ratio"])
        self.assertIsNone(parsed.rows[0]["sum_toptrader_long_short_ratio"])
        self.assertIsNone(parsed.rows[0]["sum_taker_long_short_vol_ratio"])
        self.assertEqual(
            diagnostics["column_status"]["count_toptrader_long_short_ratio"], "EMPTY"
        )
        self.assertEqual(
            diagnostics["column_status"]["sum_taker_long_short_vol_ratio"], "EMPTY"
        )

    def test_conflicting_duplicate_metrics_rows_block(self):
        rows = [
            ["1", "2", "3", "4", "5", "6"],
            ["1", "2", "3", "4", "5", "7"],
        ]
        csv_text = self._metrics_csv("2020-12-01 00:00:00", rows)
        with self.assertRaises(backfill.BackfillIntegrityError):
            backfill._metrics_payload(csv_text.encode(), "BTCUSDT")


class BackfillExecutionTests(unittest.TestCase):
    def _price_spec(self, month=date(2023, 1, 1)):
        return fetch.ObjectSpec("BTCUSDT", "klines", "monthly", month, "1h", "primary_1h")

    def _run(self, output, plan, transport, limits=None):
        now = datetime(2023, 4, 15, tzinfo=timezone.utc)
        clock = FakeClock()
        return backfill.run_backfill(
            output, symbol="BTCUSDT", from_month="2023-01", to_month="2023-03",
            transport=transport, limits=limits or tiny_limits(),
            wall_clock=fixed_clock(now), monotonic_clock=clock,
            sleeper=clock.sleep, discover_bounds=False, plan_override=plan,
        )

    def test_checksum_404_is_a_known_nonblocking_gap(self):
        spec = self._price_spec()
        transport = FakeTransport({
            spec.checksum_url: fetch.HTTPResponse(404, {}, b""),
        })
        with tempfile.TemporaryDirectory() as temp:
            report = self._run(temp, (spec,), transport)
            checkpoint = fetch.OutputStore(temp).read_json(backfill.CHECKPOINT_PATH)
        self.assertEqual(report["status"], "COMPLETE_WITH_ABSENCES")
        self.assertEqual(report["known_gap_count"], 1)
        self.assertEqual(checkpoint["objects"][0]["status"], "ABSENT_CONFIRMED")
        self.assertEqual(checkpoint["objects"][0]["absence_date"], "2023-01-01")
        self.assertEqual(report["data_gate_usdm"]["status"], "DEGRADED")
        self.assertTrue(any(
            item.startswith("classified_archive_or_aggregation_gaps:")
            for item in report["data_gate_usdm"]["warnings"]
        ))
        self.assertEqual([call["url"] for call in transport.calls], [spec.checksum_url])

    def test_corrupt_zip_with_valid_checksum_halts(self):
        spec = self._price_spec()
        corrupt = b"not a zip archive"
        routes = {}
        add_routes(routes, spec, corrupt)
        transport = FakeTransport(routes)
        with tempfile.TemporaryDirectory() as temp:
            report = self._run(temp, (spec,), transport)
        self.assertEqual(report["status"], "HALTED")
        self.assertIn("ZIP_INVALID", report["stop_reason"])

    def test_request_limit_counts_sidecar_and_zip_requests(self):
        spec = self._price_spec()
        routes = {}
        add_routes(routes, spec, make_zip(kline_csv(datetime(2023, 1, 1, tzinfo=timezone.utc))))
        transport = FakeTransport(routes)
        with tempfile.TemporaryDirectory() as temp:
            report = self._run(temp, (spec,), transport, tiny_limits(max_requests=1))
        self.assertEqual(report["status"], "HALTED")
        self.assertEqual(report["requests_used"], 1)
        self.assertEqual(len(transport.calls), 1)

    def test_checkpoint_resumes_without_redownloading_verified_objects(self):
        first = self._price_spec()
        second = fetch.ObjectSpec(
            "BTCUSDT", "fundingRate", "monthly", date(2023, 1, 1), None, "funding_events"
        )
        routes = {}
        add_routes(routes, first, make_zip(kline_csv(datetime(2023, 1, 1, tzinfo=timezone.utc))))
        funding = (
            "calc_time,funding_interval_hours,last_funding_rate\n"
            "1672531200000,8,0.0001\n"
        )
        add_routes(routes, second, make_zip(funding))
        transport = FakeTransport(routes)
        with tempfile.TemporaryDirectory() as temp:
            partial = self._run(temp, (first, second), transport, tiny_limits(max_requests=2))
            checkpoint = fetch.OutputStore(temp).read_json(backfill.CHECKPOINT_PATH)
            self.assertEqual(partial["status"], "HALTED")
            self.assertEqual(checkpoint["cursor"], 1)
            first_calls = len(transport.calls)
            resumed = self._run(temp, (first, second), transport, tiny_limits(max_requests=10))
            self.assertEqual(resumed["status"], "COMPLETE")
            self.assertEqual(
                len([x for x in transport.calls if x["url"] in {first.checksum_url, first.url}]), 2
            )
            self.assertEqual(len(transport.calls) - first_calls, 2)
            self.assertEqual(resumed["objects_verified_total"], 2)

    def test_stable_csv_bytes_across_two_independent_executions(self):
        spec = self._price_spec()
        payload = make_zip(kline_csv(datetime(2023, 1, 1, tzinfo=timezone.utc), 24))
        routes = {}
        add_routes(routes, spec, payload)
        now = datetime(2023, 4, 15, tzinfo=timezone.utc)
        outputs = []
        for _ in range(2):
            with tempfile.TemporaryDirectory() as temp:
                clock = FakeClock()
                report = backfill.run_backfill(
                    temp, symbol="BTCUSDT", from_month="2023-01", to_month="2023-03",
                    transport=FakeTransport(routes), limits=tiny_limits(),
                    wall_clock=fixed_clock(now), monotonic_clock=clock,
                    sleeper=clock.sleep, discover_bounds=False, plan_override=(spec,),
                )
                self.assertEqual(report["status"], "COMPLETE")
                path = Path(temp) / backfill.ROOT / "klines" / "1d" / "BTCUSDT.csv"
                self.assertTrue(path.is_file())
                outputs.append(path.read_bytes())
        self.assertEqual(outputs[0], outputs[1])

    def test_manifest_contains_source_and_derived_sha256_without_raw_metrics_5m(self):
        spec = self._price_spec()
        routes = {}
        add_routes(routes, spec, make_zip(kline_csv(datetime(2023, 1, 1, tzinfo=timezone.utc), 24)))
        with tempfile.TemporaryDirectory() as temp:
            self._run(temp, (spec,), FakeTransport(routes))
            manifest = fetch.OutputStore(temp).read_json(backfill.MANIFEST_PATH)
        self.assertTrue(manifest["source_zip_hashes"])
        self.assertTrue(manifest["outputs"])
        for item in manifest["source_zip_hashes"]:
            self.assertEqual(len(item["source_zip_sha256"]), 64)
            self.assertTrue(item["checksum_verified"])
        for item in manifest["outputs"]:
            self.assertEqual(len(item["sha256"]), 64)
        self.assertFalse(manifest["parameters"]["metrics_5m_raw_saved"])


if __name__ == "__main__":
    unittest.main()
