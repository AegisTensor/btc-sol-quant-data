from __future__ import annotations

import csv
import hashlib
import io
import sys
import unittest
import zipfile
from datetime import date

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import inventory_usdm_public_data as inventory  # noqa: E402


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class FakeClient:
    def __init__(self, status=404, payload=b""):
        self.status = status
        self.payload = payload
        self.response_cache = {}
        self.budget = inventory.RequestBudget(
            max_requests=400, min_interval=0, max_runtime=600
        )

    def get(self, url, max_bytes):
        response = {
            "http_status": self.status,
            "error": None if self.status == 200 else f"HTTP_{self.status}",
            "bytes": len(self.payload),
            "data": self.payload if self.status == 200 else None,
            "final_url": url,
        }
        self.response_cache[url] = response
        self.budget.request_count += 1
        return response


def make_zip(member_name: str, content: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member_name, content)
    return buffer.getvalue()


class UsdmPublicArchiveInventoryTests(unittest.TestCase):
    def test_series_matrix_covers_five_symbols_and_seventy_series(self):
        specs = inventory.build_series_specs()
        self.assertEqual(
            {item["symbol"] for item in specs},
            {"BTCUSDT", "ETHUSDT", "SOLUSDT", "DAMDUSDT", "LITUSDT"},
        )
        self.assertEqual(len(specs), 70)
        for dataset in inventory.PRICE_DATASETS:
            for interval in ("1h", "4h", "1d"):
                self.assertEqual(
                    sum(
                        item["dataset"] == dataset and item["interval"] == interval
                        for item in specs
                    ),
                    5,
                )
        self.assertEqual(sum(item["dataset"] == "metrics" for item in specs), 5)
        self.assertEqual(sum(item["dataset"] == "fundingRate" for item in specs), 5)
        self.assertTrue(all(
            item["period"] == "monthly"
            for item in specs if item["dataset"] == "fundingRate"
        ))

    def test_object_keys_follow_official_daily_and_monthly_path_patterns(self):
        day = date(2026, 12, 17)
        month = date(2026, 11, 1)
        self.assertEqual(
            inventory.object_key({
                "symbol": "BTCUSDT", "dataset": "klines",
                "period": "daily", "interval": "1h",
            }, day),
            "data/futures/um/daily/klines/BTCUSDT/1h/BTCUSDT-1h-2026-12-17.zip",
        )
        self.assertEqual(
            inventory.object_key({
                "symbol": "ETHUSDT", "dataset": "metrics",
                "period": "daily", "interval": None,
            }, day),
            "data/futures/um/daily/metrics/ETHUSDT/ETHUSDT-metrics-2026-12-17.zip",
        )
        self.assertEqual(
            inventory.object_key({
                "symbol": "SOLUSDT", "dataset": "fundingRate",
                "period": "monthly", "interval": None,
            }, month),
            "data/futures/um/monthly/fundingRate/SOLUSDT/SOLUSDT-fundingRate-2026-11.zip",
        )

    def test_checksum_sidecar_url_is_direct_and_has_no_listing_query(self):
        key = "data/futures/um/daily/klines/BTCUSDT/1h/BTCUSDT-1h-2026-12-17.zip"
        url = inventory.checksum_url(key)
        self.assertEqual(
            url,
            "https://data.binance.vision/" + key + ".CHECKSUM",
        )
        self.assertNotIn("?prefix=", url)
        self.assertTrue(inventory.is_official_url(url))

    def test_only_https_exact_official_host_is_allowed(self):
        self.assertTrue(inventory.is_official_url("https://data.binance.vision/a"))
        self.assertFalse(inventory.is_official_url("http://data.binance.vision/a"))
        self.assertFalse(inventory.is_official_url("https://s3.amazonaws.com/a"))
        self.assertFalse(inventory.is_official_url("https://sub.data.binance.vision/a"))
        self.assertFalse(inventory.is_official_url("https://data.binance.vision:444/a"))

    def test_request_budget_counts_every_request_and_enforces_one_second_gap(self):
        clock = FakeClock()
        budget = inventory.RequestBudget(
            max_requests=2, min_interval=1.0, max_runtime=20,
            clock=clock, sleeper=clock.sleep,
        )
        self.assertTrue(budget.acquire())
        self.assertTrue(budget.acquire())
        self.assertEqual(clock.now, 1.0)
        self.assertFalse(budget.acquire())
        self.assertEqual(budget.request_count, 2)
        self.assertEqual(budget.stop_reason, "MAX_REQUESTS_REACHED")

    def test_monthly_search_indices_are_calendar_months_not_days(self):
        low, high = inventory.search_range("monthly", date(2026, 12, 18))
        self.assertEqual(inventory.index_to_date(low, "monthly"), date(2020, 1, 1))
        self.assertEqual(inventory.index_to_date(high, "monthly"), date(2026, 11, 1))
        daily_low, daily_high = inventory.search_range("daily", date(2026, 12, 18))
        self.assertEqual(inventory.index_to_date(daily_low), date(2020, 1, 1))
        self.assertEqual(inventory.index_to_date(daily_high), date(2026, 12, 17))

    def test_binary_search_state_finds_first_present_date(self):
        state = {
            "boundary": "first", "left": 0, "right": 31, "status": "IN_PROGRESS",
        }
        while state["status"] == "IN_PROGRESS":
            middle = (state["left"] + state["right"]) // 2
            inventory.advance_boundary_state(state, middle >= 11)
        self.assertEqual(state["right"], 11)
        self.assertEqual(state["status"], "EXACT")

    def test_binary_search_state_finds_last_present_date(self):
        state = {
            "boundary": "last", "left": 0, "right": 31, "status": "IN_PROGRESS",
        }
        while state["status"] == "IN_PROGRESS":
            middle = (state["left"] + state["right"]) // 2
            inventory.advance_boundary_state(state, middle <= 23)
        self.assertEqual(state["left"], 23)
        self.assertEqual(state["status"], "EXACT")

    def test_anchor_evidence_creates_both_boundary_searches(self):
        record = {
            "first_available_date_in_scope": None,
            "last_available_date_in_scope": None,
        }
        anchors = [
            (0, {"date": "2020-01-01", "http_status": 404, "exists": False}),
            (15, {"date": "2023-12-31", "http_status": 200, "exists": True}),
            (31, {"date": "2026-12-17", "http_status": 404, "exists": False}),
        ]
        states = inventory.initial_boundary_states(record, anchors, 0, 31)
        self.assertEqual({item["boundary"] for item in states}, {"first", "last"})
        self.assertEqual(record["first_boundary_status"], "NOT_SEARCHED")
        self.assertEqual(record["last_boundary_status"], "NOT_SEARCHED")

    def test_probe_records_http_404_as_missing_date(self):
        client = FakeClient(status=404)
        spec = {
            "symbol": "BTCUSDT", "dataset": "metrics",
            "period": "daily", "interval": None,
        }
        probe = inventory.probe_date(spec, date(2026, 12, 17), client)
        self.assertEqual(probe["http_status"], 404)
        self.assertTrue(probe["missing_404"])
        self.assertFalse(probe["exists"])
        self.assertIn(".CHECKSUM", probe["checksum_url"])

    def test_checksum_parser_selects_matching_file(self):
        expected = "b" * 64
        content = f"{'a' * 64} other.zip\n{expected} BTCUSDT-1h-2026-12-17.zip\n"
        self.assertEqual(
            inventory.extract_checksum(content, "BTCUSDT-1h-2026-12-17.zip"),
            expected,
        )

    def test_metrics_sample_reports_observed_header_and_rows(self):
        payload = (
            "create_time,symbol,sum_open_interest\n"
            "2026-06-01 00:00:00,BTCUSDT,100\n"
            "2026-06-01 00:05:00,BTCUSDT,101\n"
            "2026-06-01 00:10:00,BTCUSDT,102\n"
        )
        result = inventory.inspect_csv_sample(
            make_zip("BTCUSDT-metrics-2026-06-01.csv", payload), "metrics"
        )
        self.assertEqual(result["inspection_status"], "OK")
        self.assertTrue(result["header_present"])
        self.assertEqual(result["columns"], ["create_time", "symbol", "sum_open_interest"])
        self.assertEqual(result["sample_rows_examined"], 3)
        self.assertEqual(len(result["sample_rows_preview"]), 3)
        self.assertEqual(result["median_observed_interval_ms"], 300_000)

    def test_funding_sample_preserves_observed_schema(self):
        payload = (
            "calc_time,symbol,funding_rate\n"
            "2026-06-01 00:00:00,BTCUSDT,0.0001\n"
            "2026-06-01 08:00:00,BTCUSDT,0.0002\n"
            "2026-06-01 16:00:00,BTCUSDT,0.0003\n"
        )
        result = inventory.inspect_csv_sample(
            make_zip("BTCUSDT-fundingRate-2026-06.csv", payload), "fundingRate"
        )
        self.assertEqual(result["inspection_status"], "OK")
        self.assertEqual(result["columns"], ["calc_time", "symbol", "funding_rate"])
        self.assertEqual(result["columns_source"], "observed_csv_header")
        self.assertEqual(result["timestamp_column"], "calc_time")
        self.assertEqual(result["median_observed_interval_ms"], 8 * 60 * 60 * 1000)

    def test_headerless_kline_sample_uses_readme_positional_schema(self):
        payload = (
            "1499040000000,0.016,0.8,0.015,0.0157,100,1499043599999,1000,10,20,30,0\n"
            "1499043600000,0.0157,0.8,0.015,0.0158,101,1499047199999,1001,11,21,31,0\n"
        )
        result = inventory.inspect_csv_sample(
            make_zip("BTCUSDT-1h-2017-07-03.csv", payload), "klines"
        )
        self.assertEqual(result["inspection_status"], "OK")
        self.assertFalse(result["header_present"])
        self.assertEqual(result["column_count"], 12)
        self.assertEqual(
            result["columns_source"],
            "binance_public_data_readme_positional_schema",
        )
        self.assertEqual(result["median_observed_interval_ms"], 3_600_000)

    def test_sample_families_are_six_and_only_kline_interval_is_one_hour(self):
        self.assertEqual(len(inventory.SAMPLE_FAMILIES), 6)
        self.assertEqual(
            {name for name, _ in inventory.SAMPLE_FAMILIES},
            {
                "metrics", "fundingRate", "klines", "markPriceKlines",
                "indexPriceKlines", "premiumIndexKlines",
            },
        )
        self.assertTrue(all(
            interval is None if dataset in {"metrics", "fundingRate"} else interval == "1h"
            for dataset, interval in inventory.SAMPLE_FAMILIES
        ))


if __name__ == "__main__":
    unittest.main()
