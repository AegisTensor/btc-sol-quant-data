from __future__ import annotations

import csv
import io
import sys
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import inventory_usdm_public_data as inventory  # noqa: E402


class UsdmPublicArchiveInventoryTests(unittest.TestCase):
    def test_prefix_inventory_covers_four_sample_symbols_and_expected_families(self):
        specs = inventory.build_prefix_specs()
        symbols = {item["symbol"] for item in specs}
        self.assertEqual(symbols, {"BTCUSDT", "SOLUSDT", "DAMDUSDT", "LITUSDT"})
        self.assertEqual(len(specs), 108)
        self.assertTrue(any(item["dataset"] == "metrics" for item in specs))
        self.assertTrue(any(item["dataset"] == "fundingRate" and item["period"] == "monthly" for item in specs))
        for dataset in inventory.PRICE_DATASETS:
            for interval in ("1h", "4h", "1d"):
                self.assertTrue(any(
                    item["dataset"] == dataset
                    and item["interval"] == interval
                    and item["period"] == "daily"
                    for item in specs
                ))

    def test_listing_url_stays_on_official_website(self):
        url = inventory.listing_url("data/futures/um/daily/metrics/BTCUSDT/")
        self.assertTrue(url.startswith("https://data.binance.vision/?prefix="))
        self.assertNotIn("s3-ap-northeast-1.amazonaws.com", url)

    def test_extract_listing_links_collects_zip_and_next_page(self):
        anchors = [
            {"text": "BTCUSDT-metrics-2026-12-15.zip", "href": "/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-2026-12-15.zip", "rel": "", "title": ""},
            {"text": "BTCUSDT-metrics-2026-12-15.zip.CHECKSUM", "href": "/sidecar", "rel": "", "title": ""},
            {"text": "Next", "href": "?prefix=data%2Fsample%2F&marker=page2", "rel": "next", "title": ""},
        ]
        files, next_url = inventory.extract_listing_links(
            anchors, "https://data.binance.vision/?prefix=data%2Fsample%2F"
        )
        self.assertEqual(files, {"BTCUSDT-metrics-2026-12-15.zip"})
        self.assertIn("marker=page2", next_url)

    def test_resolution_inference_uses_median_positive_interval(self):
        values = [
            "2026-06-01T00:00:00Z",
            "2026-06-01T00:05:00Z",
            "2026-06-01T00:10:00Z",
            "2026-06-01T00:10:00Z",
            "2026-06-01T00:15:00Z",
        ]
        self.assertEqual(inventory.infer_resolution_ms(values), 300_000)

    def test_checksum_parser_prefers_matching_filename_line(self):
        first = "a" * 64
        expected = "b" * 64
        content = f"{first} other.zip\n{expected} BTCUSDT-metrics-2026-12-15.zip\n"
        self.assertEqual(
            inventory.extract_checksum(content, "BTCUSDT-metrics-2026-12-15.zip"),
            expected,
        )

    def test_metrics_sample_reports_actual_header_and_five_minute_spacing(self):
        payload = (
            "create_time,symbol,sum_open_interest,sum_open_interest_value,"
            "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
            "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
            "2026-06-01 00:00:00,BTCUSDT,100,1000,0.7,1.1,0.8,0.9\n"
            "2026-06-01 00:05:00,BTCUSDT,101,1010,0.7,1.1,0.8,0.9\n"
            "2026-06-01 00:10:00,BTCUSDT,102,1020,0.7,1.1,0.8,0.9\n"
        )
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("BTCUSDT-metrics-2026-06-01.csv", payload)
        result = inventory.inspect_csv_sample(buffer.getvalue(), "metrics")
        self.assertEqual(result["inspection_status"], "OK")
        self.assertTrue(result["header_present"])
        self.assertEqual(result["column_count"], 8)
        self.assertEqual(result["columns"][0], "create_time")
        self.assertEqual(result["median_observed_interval_ms"], 300_000)

    def test_funding_sample_detects_calc_time_header_without_inventing_schema(self):
        payload = (
            "calc_time,symbol,funding_rate\n"
            "2026-06-01 00:00:00,BTCUSDT,0.0001\n"
            "2026-06-01 08:00:00,BTCUSDT,0.0002\n"
            "2026-06-01 16:00:00,BTCUSDT,0.0003\n"
        )
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("BTCUSDT-fundingRate-2026-06.zip", payload)
        result = inventory.inspect_csv_sample(buffer.getvalue(), "fundingRate")
        self.assertEqual(result["inspection_status"], "OK")
        self.assertTrue(result["header_present"])
        self.assertEqual(result["columns"], ["calc_time", "symbol", "funding_rate"])
        self.assertEqual(result["columns_source"], "observed_csv_header")
        self.assertEqual(result["timestamp_column"], "calc_time")
        self.assertEqual(result["median_observed_interval_ms"], 8 * 60 * 60 * 1000)

    def test_headerless_kline_sample_uses_documented_positional_schema(self):
        payload = (
            "1499040000000,0.016,0.8,0.015,0.0157,100,1499043599999,1000,10,20,30,0\n"
            "1499043600000,0.0157,0.8,0.015,0.0158,101,1499047199999,1001,11,21,31,0\n"
        )
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("BTCUSDT-1h-2017-07-03.csv", payload)
        result = inventory.inspect_csv_sample(buffer.getvalue(), "klines")
        self.assertEqual(result["inspection_status"], "OK")
        self.assertFalse(result["header_present"])
        self.assertEqual(result["column_count"], 12)
        self.assertEqual(result["columns_source"], "binance_public_data_readme")
        self.assertEqual(result["median_observed_interval_ms"], 3_600_000)

    def test_partial_listing_never_exposes_first_last_as_exact(self):
        records = [{
            "symbol": "BTCUSDT",
            "dataset": "metrics",
            "period": "daily",
            "interval": None,
            "prefix": "data/futures/um/daily/metrics/BTCUSDT/",
            "listing_status": "LISTED_PARTIAL",
            "http_status": 200,
            "files_count": 4,
            "first_file": None,
            "last_file": None,
            "first_file_observed": "BTCUSDT-metrics-2026-12-01.zip",
            "last_file_observed": "BTCUSDT-metrics-2026-12-04.zip",
            "listing_complete": False,
            "pages": 4,
        }]
        checksums = [{
            "dataset": "metrics",
            "verification_status": "NO_REPRESENTATIVE_ZIP_LISTED",
        }]
        summary = inventory.build_logical_dataset_summaries(records, checksums)[0]
        listing = summary["listings_by_symbol_period_and_interval"][0]
        self.assertIsNone(listing["first_file"])
        self.assertIsNone(listing["last_file"])
        self.assertFalse(listing["listing_complete"])
        self.assertEqual(listing["first_file_observed"], "BTCUSDT-metrics-2026-12-01.zip")

    def test_checksum_targets_are_one_per_logical_dataset(self):
        groups = inventory.build_checksum_targets([])
        self.assertEqual(len(groups), 6)
        self.assertEqual(
            {item["dataset"] for item in groups},
            {
                "metrics", "fundingRate", "klines", "markPriceKlines",
                "indexPriceKlines", "premiumIndexKlines",
            },
        )
        self.assertEqual(
            sum(item["verification_status"] == "NO_REPRESENTATIVE_ZIP_LISTED" for item in groups),
            6,
        )
        self.assertTrue(all(
            item["sample_interval"] in (None, "1h") for item in groups
        ))


if __name__ == "__main__":
    unittest.main()
