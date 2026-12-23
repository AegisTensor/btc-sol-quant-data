from __future__ import annotations

import hashlib
import io
import json
import sys
import tempfile
import threading
import unittest
import zipfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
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
            enable_daily_gap_fill=False,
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
        self.assertEqual(checkpoint["objects"][0]["gap"]["date"], "2023-01-01")
        self.assertIn("key", checkpoint["objects"][0])
        self.assertNotIn("dataset", checkpoint["objects"][0])
        self.assertNotIn("period_start", checkpoint["objects"][0])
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
            store = fetch.OutputStore(temp)
            _, funding_events = backfill._read_csv(
                store.safe_path(f"{backfill.ROOT}/funding_rate/events/BTCUSDT.csv")
            )
            _, funding_hourly = backfill._read_csv(
                store.safe_path(f"{backfill.ROOT}/funding_rate/1h/BTCUSDT.csv")
            )
            self.assertEqual(len(funding_events), 1)
            self.assertEqual(funding_hourly[0]["funding_event_count"], "1")
            self.assertEqual(funding_hourly[0]["funding_rate_last"], "0.0001")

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
                    enable_daily_gap_fill=False,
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
        self.assertGreater(manifest["source_zip_count"], 0)
        verified_objects = [
            item for item in manifest["objects"] if item["status"] == "PRESENT_VERIFIED"
        ]
        self.assertTrue(verified_objects)
        for item in verified_objects:
            self.assertEqual(len(item["source_zip_sha256"]), 64)
            self.assertTrue(item["checksum_verified"])
            self.assertNotIn("url", item)
            self.assertNotIn("csv_member", item)
        for item in manifest["outputs"]:
            self.assertEqual(len(item["sha256"]), 64)
        self.assertFalse(manifest["parameters"]["metrics_5m_raw_saved"])




    def test_microsecond_clock_metadata_and_historical_gate_end_to_end(self):
        present = self._price_spec()
        absent = fetch.ObjectSpec(
            "BTCUSDT", "markPriceKlines", "monthly", date(2023, 1, 1), "1h", "primary_1h"
        )
        routes = {}
        add_routes(
            routes, present,
            make_zip(kline_csv(datetime(2023, 1, 1, tzinfo=timezone.utc))),
        )
        routes[absent.checksum_url] = fetch.HTTPResponse(404, {}, b"")
        transport = FakeTransport(routes)
        now = datetime(2026, 12, 23, 2, 34, 14, 851621, tzinfo=timezone.utc)
        clock = FakeClock()

        with tempfile.TemporaryDirectory() as temp:
            result = backfill.run_backfill(
                temp, symbol="BTCUSDT", from_month="2023-01", to_month="2023-03",
                transport=transport, limits=tiny_limits(),
                wall_clock=fixed_clock(now), monotonic_clock=clock,
                sleeper=clock.sleep, discover_bounds=False,
                plan_override=(present, absent), enable_daily_gap_fill=False,
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            checkpoint = store.read_json(backfill.CHECKPOINT_PATH)
            gate = store.read_json(backfill.GATE_JSON_PATH)

        self.assertEqual(result["status"], "COMPLETE_WITH_ABSENCES")
        self.assertEqual(gate["status"], "HISTORICAL_RANGE_COMPLETE")
        self.assertFalse(gate["errors"])
        self.assertEqual(gate["latest_publishable_month"], "2026-11")
        self.assertTrue(any(
            item.startswith("classified_archive_or_aggregation_gaps:")
            for item in gate["warnings"]
        ))
        self.assertTrue(any(
            item.startswith("historical_range_ends_before_latest_publishable_month:")
            for item in gate["warnings"]
        ))

        metadata_timestamps = [
            manifest["generated_at_utc"],
            manifest["objects"][0]["downloaded_at_utc"],
            checkpoint["created_at_utc"],
            checkpoint["updated_at_utc"],
            checkpoint["last_execution"]["started_at_utc"],
            checkpoint["last_execution"]["finished_at_utc"],
            result["started_at_utc"],
            result["finished_at_utc"],
            gate["evaluated_at_utc"],
        ]
        for value in metadata_timestamps:
            self.assertRegex(value, r"\.\d{3}\+00:00$")
            self.assertEqual(core.normalize_timestamp(value), 1797993254851)
        self.assertEqual(manifest["generated_at_utc"], "2026-12-23T02:34:14.851+00:00")
        self.assertEqual(result["requests_used"], 3)
        self.assertEqual(len(transport.calls), 3)
        with self.assertRaises(ValueError):
            core.normalize_timestamp("2026-12-23T02:34:14.851621+00:00")


def metrics_day_csv(day: date, *, empty_columns: bool, duplicate_first: bool) -> str:
    header = ",".join(core.METRICS_COLUMNS)
    values = (
        ["100", "200", "", "", "1.5", ""]
        if empty_columns else ["100", "200", "3", "4", "5", "6"]
    )
    timestamps = [
        datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc),
        datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc) + timedelta(minutes=5),
    ]
    rows = []
    for index, timestamp in enumerate(timestamps):
        row = ",".join([
            timestamp.strftime("%Y-%m-%d %H:%M:%S"), "BTCUSDT", *values,
        ])
        rows.append(row)
        if index == 0 and duplicate_first:
            rows.append(row)
    return header + "\n" + "\n".join(rows) + "\n"


def direct_aggregate_csv(rows, dataset):
    lines = []
    for row in rows:
        fields = [
            row["open_time"], row["open"], row["high"], row["low"], row["close"],
            row.get("volume", "0"), row["close_time"], row.get("quote_asset_volume", "0"),
            row.get("number_of_trades", "0"),
            row.get("taker_buy_base_asset_volume", "0"),
            row.get("taker_buy_quote_asset_volume", "0"), "0",
        ]
        lines.append(",".join(str(value) for value in fields))
    return "\n".join(lines) + "\n"


class BackfillExpandedIntegrationTests(unittest.TestCase):
    def test_metrics_multi_day_backfill_writes_aggregates_and_rle_profiles(self):
        days = (
            (date(2020, 12, 1), False, True),
            (date(2020, 12, 2), False, True),
            (date(2022, 3, 1), True, False),
            (date(2022, 3, 2), True, False),
        )
        plan = tuple(
            fetch.ObjectSpec("BTCUSDT", "metrics", "daily", day, None, "metrics_5m")
            for day, _, _ in days
        )
        routes = {}
        for day, empty, duplicate in days:
            spec = next(item for item in plan if item.when == day)
            add_routes(
                routes, spec,
                make_zip(metrics_day_csv(
                    day, empty_columns=empty, duplicate_first=duplicate
                )),
            )
        transport = FakeTransport(routes)
        now = datetime(2022, 4, 15, tzinfo=timezone.utc)
        clock = FakeClock()
        with tempfile.TemporaryDirectory() as temp:
            report = backfill.run_backfill(
                temp, symbol="BTCUSDT", from_month="2020-12", to_month="2022-03",
                transport=transport, limits=tiny_limits(),
                wall_clock=fixed_clock(now), monotonic_clock=clock,
                sleeper=clock.sleep, discover_bounds=False, plan_override=plan,
                enable_daily_gap_fill=False,
            )
            store = fetch.OutputStore(temp)
            output_path = store.safe_path(
                f"{backfill.ROOT}/metrics/1h/BTCUSDT.csv"
            )
            output_exists = output_path.is_file()
            fields, hourly = backfill._read_csv(output_path)
            profile_path = store.safe_path(
                backfill._metrics_profile_report_path("BTCUSDT")
            )
            profile = store.read_json(backfill._metrics_profile_report_path("BTCUSDT"))
            manifest = store.read_json(backfill.MANIFEST_PATH)
            checkpoint = store.read_json(backfill.CHECKPOINT_PATH)

        self.assertTrue(output_exists, report["status"])

        self.assertEqual(len(hourly), 4)
        self.assertIn("sum_open_interest_last", fields)
        self.assertEqual(
            [item["duplicate_exact_count"] for item in manifest["objects"]],
            [1, 1, 0, 0],
        )
        self.assertEqual(profile["day_count"], 4)
        self.assertEqual(profile["run_count"], 2)
        self.assertEqual(profile["runs"][0]["start_date"], "2020-12-01")
        self.assertEqual(profile["runs"][0]["end_date"], "2020-12-02")
        self.assertEqual(profile["runs"][0]["columns"]["sum_open_interest"], "FULL")
        self.assertEqual(profile["runs"][1]["start_date"], "2022-03-01")
        self.assertEqual(profile["runs"][1]["end_date"], "2022-03-02")
        self.assertEqual(profile["runs"][1]["columns"]["count_toptrader_long_short_ratio"], "EMPTY")
        self.assertEqual(profile["runs"][1]["columns"]["sum_taker_long_short_vol_ratio"], "EMPTY")
        self.assertNotIn("metrics_daily_profiles", manifest)
        self.assertNotIn("column_status", manifest["objects"][0])
        self.assertNotIn("metrics_profile", manifest["objects"][0])
        self.assertNotIn("validation", manifest["arbitration_sample"])
        self.assertNotIn("metrics_day_profiles", checkpoint)
        self.assertNotIn("probe_cache", checkpoint)
        self.assertIn(
            f"{backfill.ROOT}/metrics/1h/BTCUSDT.csv",
            [item["path"] for item in report["output_file_sizes"]],
        )
        self.assertTrue(any(
            item["path"].endswith("metrics_column_profiles_BTCUSDT.json")
            for item in report["output_file_sizes"]
        ))
        self.assertTrue(any("metrics_column_empty" in warning
                            for warning in report["data_gate_usdm"]["warnings"]))

    def test_arbitration_bucket_detail_is_external_and_manifest_keeps_counts_only(self):
        sample_month = date(2023, 2, 1)
        plan = []
        routes = {}
        for dataset in backfill.PRICE_FAMILIES:
            source_spec = fetch.ObjectSpec(
                "BTCUSDT", dataset, "monthly", sample_month, "1h", "primary_1h"
            )
            source_text = kline_csv(datetime(2023, 2, 1, tzinfo=timezone.utc), 24)
            source_payload = make_zip(source_text)
            add_routes(routes, source_spec, source_payload)
            parsed = core.parse_csv(source_text.encode(), dataset, "BTCUSDT")
            for interval, millis in (("4h", 4 * 3_600_000), ("1d", 24 * 3_600_000)):
                direct_spec = fetch.ObjectSpec(
                    "BTCUSDT", dataset, "monthly", sample_month, interval,
                    f"direct_validation_{interval}",
                )
                aggregated, discarded = core.aggregate_ohlcv_1h(
                    parsed.rows, millis, dataset
                )
                self.assertEqual(discarded, ())
                direct_payload = make_zip(direct_aggregate_csv(aggregated, dataset))
                add_routes(routes, direct_spec, direct_payload)
                plan.append(direct_spec)
            plan.insert(len(plan) - 2, source_spec)

        transport = FakeTransport(routes)
        now = datetime(2023, 4, 15, tzinfo=timezone.utc)
        clock = FakeClock()
        with tempfile.TemporaryDirectory() as temp:
            result = backfill.run_backfill(
                temp, symbol="BTCUSDT", from_month="2023-01", to_month="2023-03",
                transport=transport, limits=tiny_limits(100),
                wall_clock=fixed_clock(now), monotonic_clock=clock,
                sleeper=clock.sleep, discover_bounds=False, plan_override=tuple(plan),
                enable_daily_gap_fill=False,
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            detail_path = backfill._arbitration_report_path("BTCUSDT")
            detail = store.read_json(detail_path)

        self.assertEqual(manifest["arbitration_sample"]["status"], "COMPLETE")
        self.assertEqual(manifest["arbitration_sample"]["validation_count"], 8)
        self.assertEqual(manifest["arbitration_sample"]["bucket_count"], 28)
        self.assertNotIn("validation", manifest["arbitration_sample"])
        self.assertTrue(detail["validation"])
        self.assertTrue(any(item.get("bucket_results") for item in detail["validation"]))
        self.assertEqual(
            manifest["arbitration_sample"]["details_sha256"],
            next(item["sha256"] for item in result["output_file_sizes"]
                 if item["path"] == detail_path),
        )

    def test_premium_incomplete_buckets_and_missing_hour_are_recorded(self):
        spec = fetch.ObjectSpec(
            "BTCUSDT", "premiumIndexKlines", "monthly", date(2023, 1, 1), "1h", "primary_1h"
        )
        rows = kline_csv(datetime(2023, 1, 1, tzinfo=timezone.utc), 4).splitlines()
        sparse_payload = make_zip("\n".join([rows[0], rows[1], rows[3]]) + "\n")
        routes = {}
        add_routes(routes, spec, sparse_payload)
        with tempfile.TemporaryDirectory() as temp:
            result = BackfillExecutionTests()._run(
                temp, (spec,), FakeTransport(routes)
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            one_hour_path = store.safe_path(
                f"{backfill.ROOT}/premium_index_klines/1h/BTCUSDT.csv"
            )
            four_hour_path = store.safe_path(
                f"{backfill.ROOT}/premium_index_klines/4h/BTCUSDT.csv"
            )
            one_hour_exists = one_hour_path.is_file()
            four_hour_exists = four_hour_path.exists()

        self.assertTrue(one_hour_exists)
        self.assertFalse(four_hour_exists)
        relevant = [item for item in manifest["known_gaps"]
                    if item.get("dataset") == "premiumIndexKlines"]
        self.assertTrue(relevant)
        self.assertEqual(
            {item.get("interval") for item in relevant if "interval" in item},
            {"1h", "4h", "1d"},
        )
        self.assertTrue(all(item.get("classified") for item in relevant))
        self.assertTrue(any(
            item["path"].endswith("premium_index_klines/1h/BTCUSDT.csv")
            for item in result["output_file_sizes"]
        ))

    def test_seven_year_synthetic_plan_keeps_manifest_and_checkpoint_compact(self):
        now = datetime(2026, 12, 20, 12, tzinfo=timezone.utc)
        plan, pending, sample = backfill.build_backfill_plan(
            "BTCUSDT", date(2020, 1, 1), date(2026, 11, 1), now
        )
        records = [
            backfill._compact_object_record(spec, {
                "status": "PRESENT_VERIFIED", "row_count": 288,
                "checksum_expected_sha256": "a" * 64,
                "source_zip_sha256": "b" * 64,
                "checksum_verified": True, "zip_bytes": 12345,
                "first_timestamp_ms": 1609459200000,
                "last_timestamp_ms": 1609545600000,
                "downloaded_at_utc": "2026-12-20T00:00:00+00:00",
            })
            for spec in plan
        ]
        checkpoint = {
            "schema_version": backfill.CHECKPOINT_SCHEMA_VERSION,
            "pipeline_version": backfill.PIPELINE_VERSION,
            "symbol": "BTCUSDT", "from": "2020-01", "to": "2026-11",
            "plan_sha256": "c" * 64,
            "plan": [backfill._plan_item(item) for item in plan],
            "pending_publication": pending,
            "sample_month": sample.isoformat() if sample else None,
            "cursor": len(plan), "objects": records,
            "boundary_discovery": {
                "granularity": "monthly",
                "source": "data.binance.vision monthly klines 1h .CHECKSUM",
                "first_available_month": "2019-09",
                "last_available_month": "2026-11",
                "first_confidence": "EXACT_MONTHLY_BOUNDARY",
                "last_confidence": "SEARCH_SCOPE_END_PRESENT",
                "probe_count": 24,
            },
        }
        manifest = {
            "schema_version": 1, "pipeline_version": backfill.PIPELINE_VERSION,
            "market": "USD_M", "symbol": "BTCUSDT",
            "requested_range": {"from": "2020-01", "to": "2026-11"},
            "generated_at_utc": "2026-12-20T00:00:00+00:00",
            "boundary_discovery": checkpoint["boundary_discovery"],
            "objects": records, "pending_publication": pending,
            "family_coverage": {}, "outputs": [], "known_gaps": [],
            "anomalies": {"flagged_bucket_count": 0},
            "arbitration_sample": {
                "status": "COMPLETE", "sample_month": "2023-06",
                "validation_count": 8, "bucket_count": 28,
                "bucket_status_counts": {"PASS": 28},
                "details_path": "reports/futures_um_arbitration_BTCUSDT.json",
            },
            "metrics_column_profiles": {
                "path": "reports/futures_um_metrics_column_profiles_BTCUSDT.json",
                "bytes": 4096, "sha256": "d" * 64,
            },
        }
        manifest_bytes = (
            json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
        ).encode("utf-8")
        checkpoint_bytes = (
            json.dumps(checkpoint, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
        ).encode("utf-8")

        self.assertGreater(len(plan), 2500)
        self.assertLess(len(manifest_bytes), 2 * 1024 * 1024)
        self.assertLess(len(checkpoint_bytes) / len(plan), 1024)
        self.assertNotIn(b"validation_rows", checkpoint_bytes)
        self.assertNotIn(b"metrics_day_profiles", checkpoint_bytes)

def csv_without_open_times(text: str, excluded: set[int]) -> str:
    rows = []
    for line in text.splitlines():
        if not line:
            continue
        try:
            timestamp = int(line.split(",", 1)[0])
        except ValueError:
            continue
        if timestamp not in excluded:
            rows.append(line)
    return "\n".join(rows) + "\n"


def price_daily_specs(dataset: str, day: date):
    return fetch.ObjectSpec(
        "BTCUSDT", dataset, "daily", day, "1h", "daily_gap_fill"
    )


class DailyGapFillIntegrationTests(unittest.TestCase):
    def _monthly_spec(self, dataset, month=date(2023, 2, 1)):
        return fetch.ObjectSpec(
            "BTCUSDT", dataset, "monthly", month, "1h", "primary_1h"
        )

    def _full_month_csv(self, month, *, dataset="klines", exclusions=()):
        start = datetime.combine(month, datetime.min.time(), tzinfo=timezone.utc)
        count = backfill._month_days(month) * 24
        source = kline_csv(start, count)
        return csv_without_open_times(source, set(exclusions))

    def _daily_day_csv(self, month, day):
        source = self._full_month_csv(month)
        start_ms = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
        end_ms = start_ms + 86_400_000
        lines = [
            line for line in source.splitlines()
            if start_ms <= int(line.split(",", 1)[0]) < end_ms
        ]
        return "\n".join(lines) + "\n"

    def _premium_month_csv(self, month):
        start = datetime.combine(month, datetime.min.time(), tzinfo=timezone.utc)
        rows = []
        source = kline_csv(start, backfill._month_days(month) * 24)
        for index, line in enumerate(source.splitlines()):
            cells = line.split(",")
            opening = Decimal("-0.0012") + Decimal(index % 12) * Decimal("0.0002")
            closing = opening + Decimal("0.00003")
            cells[1] = str(opening)
            cells[2] = str(max(opening, closing) + Decimal("0.00002"))
            cells[3] = str(min(opening, closing) - Decimal("0.00002"))
            cells[4] = str(closing)
            rows.append(",".join(cells))
        return "\n".join(rows) + "\n"

    def _premium_day_csv(self, month, day):
        source = self._premium_month_csv(month)
        start_ms = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
        end_ms = start_ms + 86_400_000
        return "\n".join(
            line for line in source.splitlines()
            if start_ms <= int(line.split(",", 1)[0]) < end_ms
        ) + "\n"

    def _run_monthly(
        self, temp, month, monthly_payloads, daily_payloads, *,
        tolerance=20.0, premium_abs_tolerance=backfill.DAILY_GAP_FILL_PREMIUM_ABS_TOLERANCE,
    ):
        plan = tuple(self._monthly_spec(dataset, month) for dataset in monthly_payloads)
        routes = {}
        for spec in plan:
            add_routes(routes, spec, monthly_payloads[spec.dataset])
        for dataset_day, payload in daily_payloads.items():
            dataset, day = dataset_day
            daily_spec = price_daily_specs(dataset, day)
            if payload is None:
                routes[daily_spec.checksum_url] = fetch.HTTPResponse(404, {}, b"")
            else:
                add_routes(routes, daily_spec, payload)
        transport = FakeTransport(routes)
        now = datetime(2026, 12, 23, 3, 30, tzinfo=timezone.utc)
        clock = FakeClock()
        report = backfill.run_backfill(
            temp, symbol="BTCUSDT", from_month=month.strftime("%Y-%m"),
            to_month=month.strftime("%Y-%m"), transport=transport,
            limits=backfill.BackfillLimits(
                max_requests=4500,
                deadline_seconds=5400,
                request_interval_seconds=1,
                timeout_seconds=10,
                daily_gap_fill_continuity_tolerance_pct=tolerance,
                daily_gap_fill_premium_abs_tolerance=premium_abs_tolerance,
            ),
            wall_clock=fixed_clock(now), monotonic_clock=clock,
            sleeper=clock.sleep, discover_bounds=False, plan_override=plan,
        )
        return report, transport

    def test_premium_absolute_tolerance_accepts_negative_near_zero_daily_series(self):
        month, day = date(2023, 2, 1), date(2023, 2, 13)
        start = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
        missing = set(range(start, start + 86_400_000, 3_600_000))
        monthly = {"premiumIndexKlines": make_zip(
            csv_without_open_times(self._premium_month_csv(month), missing)
        )}
        daily = {("premiumIndexKlines", day): make_zip(self._premium_day_csv(month, day))}
        with tempfile.TemporaryDirectory() as temp:
            result, _ = self._run_monthly(
                temp, month, monthly, daily, premium_abs_tolerance=0.005,
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            rows = backfill._price_rows(store, "premiumIndexKlines", "BTCUSDT")
        fill = manifest["gap_fills"][0]
        self.assertEqual(fill["status"], "FILLED_FROM_DAILY")
        self.assertEqual(fill["candles_added"], 24)
        self.assertEqual(fill["continuity_mode"], "absolute")
        self.assertEqual(fill["continuity_tolerance_premium_abs"], "0.005")
        self.assertEqual(manifest["parameters"]["daily_gap_fill_continuity_tolerance_pct"], 2.0)
        self.assertEqual(manifest["parameters"]["daily_gap_fill_premium_abs_tolerance"], 0.005)
        self.assertTrue(any(Decimal(row["open"]) < 0 for row in rows))
        self.assertTrue(any(Decimal(row["open"]) > 0 for row in rows))
        self.assertEqual(result["status"], "COMPLETE")

    def test_premium_absolute_tolerance_rejects_whole_day_after_real_jump(self):
        month, day = date(2023, 2, 1), date(2023, 2, 13)
        start = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
        missing = set(range(start, start + 86_400_000, 3_600_000))
        monthly = {"premiumIndexKlines": make_zip(
            csv_without_open_times(self._premium_month_csv(month), missing)
        )}
        daily_lines = self._premium_day_csv(month, day).splitlines()
        cells = daily_lines[1].split(",")
        cells[1] = "0.01"
        cells[2] = "0.0101"
        cells[3] = "0.0099"
        cells[4] = "0.01005"
        daily_lines[1] = ",".join(cells)
        with tempfile.TemporaryDirectory() as temp:
            result, _ = self._run_monthly(
                temp, month, monthly,
                {("premiumIndexKlines", day): make_zip("\n".join(daily_lines) + "\n")},
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            rows = backfill._price_rows(store, "premiumIndexKlines", "BTCUSDT")
        fill = manifest["gap_fills"][0]
        self.assertEqual(fill["status"], "DAILY_VALIDATION_INCOMPLETE")
        self.assertEqual(fill["candles_added"], 0)
        self.assertTrue(any(
            item["code"] == "OPEN_CLOSE_CONTINUITY_ABOVE_TOLERANCE"
            and Decimal(item["gap_abs"]) > Decimal("0.005")
            for item in fill["anomalies"]
        ))
        self.assertTrue(missing.isdisjoint({int(row["open_time"]) for row in rows}))
        self.assertEqual(result["status"], "COMPLETE_WITH_ABSENCES")

    def test_daily_checksum_archives_for_mark_index_premium_on_feb13_and_feb24(self):
        month = date(2023, 2, 1)
        days = (date(2023, 2, 13), date(2023, 2, 24))
        datasets = ("markPriceKlines", "indexPriceKlines", "premiumIndexKlines")
        missing = set()
        for day in days:
            first = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
            missing.add(first)
            if day.day == 13:
                missing.update(first + hour * 3_600_000 for hour in range(1, 24))
        monthly = {
            dataset: make_zip(self._full_month_csv(month, dataset=dataset, exclusions=missing))
            for dataset in datasets
        }
        daily = {
            (dataset, day): make_zip(self._daily_day_csv(month, day))
            for dataset in datasets for day in days
        }
        with tempfile.TemporaryDirectory() as temp:
            result, transport = self._run_monthly(temp, month, monthly, daily)
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            outputs = {
                dataset: backfill._price_rows(store, dataset, "BTCUSDT")
                for dataset in datasets
            }
        self.assertEqual(len(manifest["gap_fills"]), 6)
        for dataset in datasets:
            self.assertEqual(len(outputs[dataset]), 28 * 24)
            for day in days:
                record = next(
                    x for x in manifest["gap_fills"]
                    if x["dataset"] == dataset and x["date"] == day.isoformat()
                )
                self.assertEqual(record["status"], "FILLED_FROM_DAILY")
                self.assertEqual(record["family"], backfill.PRICE_OUTPUT_DIRS[dataset])
                self.assertEqual(len(record["source_zip_sha256"]), 64)
                self.assertEqual(record["object_key"], price_daily_specs(dataset, day).key)
                expected_added = 24 if day.day == 13 else 1
                self.assertEqual(record["candles_added"], expected_added)
                known = next(x for x in manifest["known_gaps"]
                             if x.get("dataset") == dataset and x.get("date") == day.isoformat())
                self.assertEqual(known["status"], "FILLED_FROM_DAILY")
        daily_checksum_urls = {
            call["url"] for call in transport.calls if call["url"].endswith(".zip.CHECKSUM")
        }
        expected_checksum_urls = {
            price_daily_specs(dataset, day).checksum_url
            for dataset in datasets for day in days
        }
        self.assertEqual(len(daily_checksum_urls.intersection(expected_checksum_urls)), 6)
        self.assertEqual(result["status"], "COMPLETE")

    def test_daily_zip_containing_only_requested_missing_candles_is_accepted(self):
        month, day = date(2023, 2, 1), date(2023, 2, 24)
        missing_stamp = int(datetime.combine(
            day, datetime.min.time(), tzinfo=timezone.utc
        ).timestamp() * 1000) + 23 * 3_600_000
        daily_rows = [
            line for line in self._daily_day_csv(month, day).splitlines()
            if int(line.split(",", 1)[0]) == missing_stamp
        ]
        monthly = {
            "klines": make_zip(self._full_month_csv(month, exclusions={missing_stamp}))
        }
        with tempfile.TemporaryDirectory() as temp:
            _, _ = self._run_monthly(
                temp, month, monthly,
                {("klines", day): make_zip("\n".join(daily_rows) + "\n")},
            )
            manifest = fetch.OutputStore(temp).read_json(backfill.MANIFEST_PATH)
            rows = backfill._price_rows(fetch.OutputStore(temp), "klines", "BTCUSDT")
        fill = manifest["gap_fills"][0]
        self.assertEqual(fill["status"], "FILLED_FROM_DAILY")
        self.assertEqual(fill["candles_added"], 1)
        self.assertFalse(any(
            anomaly["code"] == "DAILY_SOURCE_MISSING_REQUIRED_HOURS"
            for anomaly in fill["anomalies"]
        ))
        self.assertIn(missing_stamp, {int(row["open_time"]) for row in rows})

    def test_daily_checksum_404_preserves_known_gap_without_blocking(self):
        month, day = date(2023, 2, 1), date(2023, 2, 24)
        dataset = "premiumIndexKlines"
        exclusions = {int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)}
        monthly = {dataset: make_zip(self._full_month_csv(month, dataset=dataset, exclusions=exclusions))}
        with tempfile.TemporaryDirectory() as temp:
            result, _ = self._run_monthly(temp, month, monthly, {(dataset, day): None})
            manifest = fetch.OutputStore(temp).read_json(backfill.MANIFEST_PATH)
        fill = manifest["gap_fills"][0]
        self.assertEqual(fill["status"], "DAILY_CHECKSUM_404")
        self.assertEqual(fill["candles_added"], 0)
        known_gap = next(
            item for item in manifest["known_gaps"]
            if item.get("dataset") == dataset and item.get("date") == day.isoformat()
        )
        self.assertEqual(known_gap["status"], "DAILY_CHECKSUM_404")
        self.assertEqual(result["status"], "COMPLETE_WITH_ABSENCES")
        self.assertNotEqual(result["data_gate_usdm"]["status"], "BLOCKED")

    def test_monthly_daily_conflict_keeps_monthly_and_fills_other_missing_hour(self):
        month, day = date(2023, 2, 1), date(2023, 2, 13)
        start = datetime.combine(month, datetime.min.time(), tzinfo=timezone.utc)
        all_rows = kline_csv(start, 28 * 24).splitlines()
        daily_text = self._daily_day_csv(month, day)
        daily_lines = daily_text.splitlines()
        conflicted_stamp = int(daily_lines[0].split(",", 1)[0])
        missing_stamp = int(daily_lines[-1].split(",", 1)[0])
        monthly_lines = []
        for line in all_rows:
            stamp = int(line.split(",", 1)[0])
            if stamp == missing_stamp:
                continue
            if stamp == conflicted_stamp:
                cells = line.split(",")
                cells[1] = str(Decimal(cells[1]) + Decimal(100))
                cells[2] = str(Decimal(cells[2]) + Decimal(100))
                cells[3] = str(Decimal(cells[3]) + Decimal(100))
                cells[4] = str(Decimal(cells[4]) + Decimal(100))
                line = ",".join(cells)
            monthly_lines.append(line)
        monthly = {"klines": make_zip("\n".join(monthly_lines) + "\n")}
        daily = {("klines", day): make_zip(daily_text)}
        with tempfile.TemporaryDirectory() as temp:
            _, _ = self._run_monthly(temp, month, monthly, daily)
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            output_rows = backfill._price_rows(store, "klines", "BTCUSDT")
        row_by_time = {int(row["open_time"]): row for row in output_rows}
        monthly_conflict_row = next(
            line for line in monthly_lines if int(line.split(",", 1)[0]) == conflicted_stamp
        ).split(",")
        self.assertEqual(row_by_time[conflicted_stamp]["open"], monthly_conflict_row[1])
        self.assertIn(missing_stamp, row_by_time)
        self.assertEqual(len(manifest["monthly_daily_conflicts"]), 1)
        self.assertEqual(manifest["monthly_daily_conflict_count"], 1)
        self.assertEqual(manifest["monthly_daily_conflict_keys"], [price_daily_specs("klines", day).key])
        conflict = manifest["monthly_daily_conflicts"][0]
        self.assertEqual(conflict["code"], "MONTHLY_DAILY_CONFLICT")
        self.assertEqual(conflict["resolution"], "KEEP_MONTHLY")
        self.assertEqual(manifest["gap_fills"][0]["candles_added"], 1)

    def test_identical_monthly_daily_overlap_is_noop_and_missing_bar_is_added(self):
        month, day = date(2023, 2, 1), date(2023, 2, 24)
        start = datetime.combine(month, datetime.min.time(), tzinfo=timezone.utc)
        monthly_lines = kline_csv(start, 28 * 24).splitlines()
        missing_stamp = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000) + 23 * 3_600_000
        monthly_lines = [
            line for line in monthly_lines if int(line.split(",", 1)[0]) != missing_stamp
        ]
        daily_text = self._daily_day_csv(month, day)
        with tempfile.TemporaryDirectory() as temp:
            _, _ = self._run_monthly(
                temp, month, {"klines": make_zip("\n".join(monthly_lines) + "\n")},
                {("klines", day): make_zip(daily_text)},
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            output_rows = backfill._price_rows(store, "klines", "BTCUSDT")
        fill = manifest["gap_fills"][0]
        self.assertEqual(fill["status"], "FILLED_FROM_DAILY")
        self.assertEqual(fill["candles_added"], 1)
        self.assertEqual(fill["identical_monthly_rows"], 23)
        self.assertEqual(sum(1 for row in output_rows if int(row["open_time"]) == missing_stamp), 1)

    def test_fill_across_month_boundary_uses_daily_keys_for_each_utc_date(self):
        jan, feb = date(2023, 1, 1), date(2023, 2, 1)
        jan_day, feb_day = date(2023, 1, 31), date(2023, 2, 1)
        combined_source = kline_csv(
            datetime.combine(jan, datetime.min.time(), tzinfo=timezone.utc), 59 * 24
        )
        month_files = {
            "markPriceKlines": {
                month: "\n".join(
                    line for line in combined_source.splitlines()
                    if datetime.fromtimestamp(int(line.split(",", 1)[0]) / 1000, tz=timezone.utc).date().month == month.month
                ) + "\n"
                for month in (jan, feb)
            }
        }
        missing = {
            (jan_day, int(datetime.combine(jan_day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000) + 23 * 3_600_000),
            (feb_day, int(datetime.combine(feb_day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)),
        }
        routes = {}
        monthly_specs = [
            backfill.fetch.ObjectSpec("BTCUSDT", "markPriceKlines", "monthly", month, "1h", "primary_1h")
            for month in (jan, feb)
        ]
        for spec in monthly_specs:
            month_text = month_files["markPriceKlines"][spec.when]
            kept = [
                line for line in month_text.splitlines()
                if (
                    datetime.fromtimestamp(
                        int(line.split(",", 1)[0]) / 1000, tz=timezone.utc
                    ).date(),
                    int(line.split(",", 1)[0]),
                ) not in missing
            ]
            add_routes(routes, spec, make_zip("\n".join(kept) + "\n"))
        daily_specs = [
            price_daily_specs("markPriceKlines", jan_day),
            price_daily_specs("markPriceKlines", feb_day),
        ]
        for spec in daily_specs:
            daily_lines = [
                line for line in combined_source.splitlines()
                if spec.when <= datetime.fromtimestamp(int(line.split(",", 1)[0]) / 1000, tz=timezone.utc).date()
                < spec.when + timedelta(days=1)
            ]
            add_routes(routes, spec, make_zip("\n".join(daily_lines) + "\n"))
        clock = FakeClock()
        now = datetime(2026, 12, 23, 3, 30, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as temp:
            report = backfill.run_backfill(
                temp, symbol="BTCUSDT", from_month="2023-01", to_month="2023-02",
                transport=FakeTransport(routes), limits=tiny_limits(),
                wall_clock=fixed_clock(now), monotonic_clock=clock,
                sleeper=clock.sleep, discover_bounds=False, plan_override=tuple(monthly_specs),
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
        filled_dates = {
            (item["dataset"], item["date"], item["status"])
            for item in manifest["gap_fills"]
        }
        self.assertIn(("markPriceKlines", "2023-01-31", "FILLED_FROM_DAILY"), filled_dates)
        self.assertIn(("markPriceKlines", "2023-02-01", "FILLED_FROM_DAILY"), filled_dates)
        self.assertIn(daily_specs[0].key, {item["object_key"] for item in manifest["gap_fills"]})
        self.assertIn(daily_specs[1].key, {item["object_key"] for item in manifest["gap_fills"]})

    def test_gap_fill_csv_and_manifest_are_stable_across_independent_runs(self):
        month, day = date(2023, 2, 1), date(2023, 2, 24)
        missing_stamp = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
        excluded = {missing_stamp}
        monthly = {"klines": make_zip(self._full_month_csv(month, exclusions=excluded))}
        daily = {("klines", day): make_zip(self._daily_day_csv(month, day))}
        outputs = []
        fill_reports = []
        for _ in range(2):
            with tempfile.TemporaryDirectory() as temp:
                report, _ = self._run_monthly(temp, month, monthly, daily)
                store = fetch.OutputStore(temp)
                rows_path = store.safe_path(backfill._relative("klines", "1h", "BTCUSDT"))
                outputs.append(rows_path.read_bytes())
                manifest = store.read_json(backfill.MANIFEST_PATH)
                fill_reports.append(manifest["gap_fills"])
        self.assertEqual(outputs[0], outputs[1])
        self.assertEqual(fill_reports[0], fill_reports[1])

    def test_daily_fill_continuity_anomaly_is_reported_and_candidate_not_inserted(self):
        month, day = date(2023, 2, 1), date(2023, 2, 13)
        missing_stamp = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)
        monthly = {"klines": make_zip(self._full_month_csv(month, exclusions={missing_stamp}))}
        daily_lines = self._daily_day_csv(month, day).splitlines()
        cells = daily_lines[0].split(",")
        cells[1] = "1000000"
        cells[2] = "1000001"
        cells[3] = "999999"
        cells[4] = "1000000"
        daily_lines[0] = ",".join(cells)
        with tempfile.TemporaryDirectory() as temp:
            _, _ = self._run_monthly(
                temp, month, monthly, {("klines", day): make_zip("\n".join(daily_lines) + "\n")},
                tolerance=1.0,
            )
            store = fetch.OutputStore(temp)
            manifest = store.read_json(backfill.MANIFEST_PATH)
            rows = backfill._price_rows(store, "klines", "BTCUSDT")
        self.assertTrue(manifest["gap_fill_anomalies"])
        self.assertTrue(any(
            item["code"] == "OPEN_CLOSE_CONTINUITY_ABOVE_TOLERANCE"
            for item in manifest["gap_fill_anomalies"]
        ))
        self.assertNotIn(missing_stamp, {int(row["open_time"]) for row in rows})



    def test_sample_arbitration_uses_daily_filled_source_instead_of_direct_only_buckets(self):
        month, missing_day = date(2023, 2, 1), date(2023, 2, 13)
        full_month = kline_csv(
            datetime.combine(month, datetime.min.time(), tzinfo=timezone.utc), 28 * 24
        )
        missing_start = int(datetime.combine(
            missing_day, datetime.min.time(), tzinfo=timezone.utc
        ).timestamp() * 1000)
        missing_times = set(range(missing_start, missing_start + 86_400_000, 3_600_000))
        routes = {}
        plan = []
        for dataset in backfill.PRICE_FAMILIES:
            monthly_spec = self._monthly_spec(dataset, month)
            dataset_full_month = (
                self._premium_month_csv(month)
                if dataset == "premiumIndexKlines" else full_month
            )
            monthly_text = csv_without_open_times(dataset_full_month, missing_times)
            add_routes(routes, monthly_spec, make_zip(monthly_text))
            plan.append(monthly_spec)

            parsed_full = core.parse_csv(dataset_full_month.encode(), dataset, "BTCUSDT")
            for interval, millis in (("4h", 4 * 3_600_000), ("1d", 24 * 3_600_000)):
                direct_spec = fetch.ObjectSpec(
                    "BTCUSDT", dataset, "monthly", month, interval,
                    f"direct_validation_{interval}",
                )
                aggregated, discarded = core.aggregate_ohlcv_1h(
                    parsed_full.rows, millis, dataset
                )
                self.assertEqual(discarded, ())
                add_routes(
                    routes, direct_spec,
                    make_zip(direct_aggregate_csv(aggregated, dataset)),
                )
                plan.append(direct_spec)

            daily_spec = price_daily_specs(dataset, missing_day)
            add_routes(
                routes, daily_spec,
                make_zip(
                    self._premium_day_csv(month, missing_day)
                    if dataset == "premiumIndexKlines"
                    else self._daily_day_csv(month, missing_day)
                ),
            )

        now = datetime(2026, 12, 23, 3, 30, tzinfo=timezone.utc)
        clock = FakeClock()
        with tempfile.TemporaryDirectory() as temp:
            result = backfill.run_backfill(
                temp, symbol="BTCUSDT", from_month="2023-02", to_month="2023-02",
                transport=FakeTransport(routes), limits=tiny_limits(100),
                wall_clock=fixed_clock(now), monotonic_clock=clock,
                sleeper=clock.sleep, discover_bounds=False, plan_override=tuple(plan),
            )
            manifest = fetch.OutputStore(temp).read_json(backfill.MANIFEST_PATH)
            detail = fetch.OutputStore(temp).read_json(backfill._arbitration_report_path("BTCUSDT"))
            store = fetch.OutputStore(temp)
            premium_4h_exists = store.safe_path(
                backfill._relative("premiumIndexKlines", "4h", "BTCUSDT")
            ).exists()
            premium_1d_exists = store.safe_path(
                backfill._relative("premiumIndexKlines", "1d", "BTCUSDT")
            ).exists()

        self.assertEqual(result["status"], "COMPLETE")
        self.assertEqual(manifest["arbitration_sample"]["status"], "COMPLETE")
        self.assertEqual(len(manifest["gap_fills"]), 4)
        self.assertTrue(all(item["status"] == "FILLED_FROM_DAILY" for item in manifest["gap_fills"]))
        premium_fill = next(
            item for item in manifest["gap_fills"] if item["dataset"] == "premiumIndexKlines"
        )
        self.assertEqual(premium_fill["candles_added"], 24)
        self.assertTrue(premium_4h_exists)
        self.assertTrue(premium_1d_exists)
        premium_validation = next(
            item for item in detail["validation"] if item["dataset"] == "premiumIndexKlines"
        )
        self.assertFalse(any(
            bucket.get("bucket_status") == "DIRECT_ONLY"
            for bucket in premium_validation.get("bucket_results", [])
        ))
        for validation in detail["validation"]:
            self.assertIn(validation["status"], {"PASS", "PASS_WITH_FLAGS"})
            self.assertFalse(any(
                bucket.get("bucket_status") == "DIRECT_ONLY"
                for bucket in validation.get("bucket_results", [])
            ), validation.get("dataset"))

if __name__ == "__main__":
    unittest.main()
