from __future__ import annotations

import hashlib
import sys
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import usdm_archive_core as core


class ArchivePathsTests(unittest.TestCase):
    def test_all_six_dataset_routes_for_all_four_symbols(self):
        for symbol in core.ALLOWED_SYMBOLS:
            for dataset in core.PRICE_DATASETS:
                key = core.archive_key(symbol, dataset, "monthly", date(2026, 11, 1), "1h")
                self.assertIn(f"/monthly/{dataset}/{symbol}/1h/", key)
                self.assertTrue(key.endswith(f"{symbol}-1h-2026-11.zip"))
            self.assertIn("/daily/metrics/", core.archive_key(symbol, "metrics", "daily", date(2026, 11, 1)))
            self.assertIn("/monthly/fundingRate/", core.archive_key(symbol, "fundingRate", "monthly", date(2026, 11, 1)))

    def test_daily_price_and_interval_validation(self):
        self.assertIn("2026-11-03", core.archive_key("BTCUSDT", "markPriceKlines", "daily", date(2026, 11, 3), "4h"))
        for interval in (None, "15m", "2h"):
            with self.assertRaises(ValueError):
                core.archive_key("BTCUSDT", "klines", "daily", date.today(), interval)

    def test_rejects_non_allowed_symbols_including_inventory_only_tickers(self):
        for symbol in ("DAMDUSDT", "LITUSDT", "BNBUSDT", "btcusdt", "BTC/USDT", ""):
            with self.assertRaises(ValueError):
                core.archive_key(symbol, "klines", "daily", date.today(), "1h")

    def test_rejects_dataset_period_and_interval_mismatch(self):
        cases = [("other", "daily", "1h"), ("metrics", "monthly", None), ("fundingRate", "daily", None), ("metrics", "daily", "1h"), ("klines", "weekly", "1h")]
        for dataset, period, interval in cases:
            with self.assertRaises(ValueError):
                core.archive_key("BTCUSDT", dataset, period, date.today(), interval)


class ChecksumTests(unittest.TestCase):
    def test_parse_single_hash_and_named_sidecar(self):
        digest = "a" * 64
        self.assertEqual(core.parse_checksum(digest + "  file.zip\\n", "file.zip"), digest)
        self.assertEqual(core.parse_checksum(digest + "\\n"), digest)

    def test_checksum_case_and_filename_match(self):
        digest = "ABCDEF0123456789" * 4
        self.assertEqual(core.parse_checksum(digest + " *archive.zip", "archive.zip"), digest.lower())

    def test_rejects_bad_empty_or_ambiguous_sidecar(self):
        values = ("", "not a hash", "a" * 63, "a" * 64 + " a.zip\\n" + "b" * 64 + " b.zip\\n")
        for value in values:
            with self.assertRaises(core.ArchiveError):
                core.parse_checksum(value, "missing.zip" if "\\n" in value else None)

    def test_verify_sha256(self):
        payload = b"verified archive"
        self.assertTrue(core.verify_sha256(payload, hashlib.sha256(payload).hexdigest()))
        self.assertFalse(core.verify_sha256(payload, "0" * 64))
        with self.assertRaises(core.ArchiveError):
            core.verify_sha256(payload, "xyz")


class TimestampTests(unittest.TestCase):
    def test_ms_and_seconds_units(self):
        self.assertEqual(core.normalize_timestamp(1700000000123, "ms"), 1700000000123)
        self.assertEqual(core.normalize_timestamp(1700000000, "s"), 1700000000000)
        self.assertEqual(core.normalize_timestamp("1700000000123", "ms"), 1700000000123)

    def test_text_timestamps_are_utc(self):
        expected = 1704067200000
        self.assertEqual(core.normalize_timestamp("2024-01-01 00:00:00"), expected)
        self.assertEqual(core.normalize_timestamp("2024-01-01T01:00:00+01:00"), expected)
        self.assertEqual(core.normalize_timestamp("2024-01-01T00:00:00Z"), expected)

    def test_rejects_ambiguous_units_invalid_values_and_sub_ms(self):
        for value, unit in ((1, "us"), ("bad", "ms"), (None, "ms"), (True, "ms"), (1.25, "ms"), (-1, "ms")):
            with self.assertRaises(ValueError):
                core.normalize_timestamp(value, unit)


class CSVParserTests(unittest.TestCase):
    def kline(self, timestamp="1704067200000"):
        return f"{timestamp},1,2,0.5,1.5,10,{int(timestamp) + 3599999},100,5,4,40,0"

    def test_klines_headerless_and_headered_all_price_families(self):
        header = ",".join(core.KLINE_COLUMNS)
        for dataset in core.PRICE_DATASETS:
            for text, has_header in ((self.kline() + "\\n", False), (header + "\\n" + self.kline() + "\\n", True)):
                parsed = core.parse_csv(text, dataset)
                self.assertEqual(len(parsed.columns), 12)
                self.assertEqual(parsed.header_present, has_header)
                self.assertEqual(len(parsed.rows), 1)

    def test_klines_schema_mismatch_width_and_type(self):
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv("1,2,3", "klines")
        bad = self.kline().replace(",1,2,", ",oops,2,")
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(bad, "markPriceKlines")

    def test_metrics_requires_exact_eight_column_header_and_text_timestamp(self):
        row = "2026-12-01 00:00:00,BTCUSDT,1,2,3,4,5,6"
        parsed = core.parse_csv(",".join(core.METRICS_COLUMNS) + "\\n" + row, "metrics")
        self.assertEqual(len(parsed.rows), 1)
        self.assertEqual(parsed.rows[0]["create_time"], "2026-12-01 00:00:00")
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(row, "metrics")
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(",".join(core.METRICS_COLUMNS[:-1]) + "\\n" + row, "metrics")

    def test_metrics_bad_symbol_or_numeric_schema(self):
        row = "2026-12-01 00:00:00,DAMDUSDT,1,2,3,4,5,6"
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(",".join(core.METRICS_COLUMNS) + "\\n" + row, "metrics")
        row = row.replace("DAMDUSDT", "BTCUSDT").replace(",1,2,", ",bad,2,")
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(",".join(core.METRICS_COLUMNS) + "\\n" + row, "metrics")

    def test_funding_three_columns_header_and_positional(self):
        row = "1704067200000,BTCUSDT,0.0001"
        for text in (",".join(core.FUNDING_COLUMNS) + "\\n" + row, row):
            parsed = core.parse_csv(text, "fundingRate")
            self.assertEqual(len(parsed.rows), 1)
            self.assertEqual(parsed.rows[0]["funding_rate"], "0.0001")

    def test_funding_bad_width_type_and_symbol(self):
        for row in ("1,BTCUSDT", "1,DAMDUSDT,0.1", "1,BTCUSDT,nope"):
            with self.assertRaises(core.SchemaMismatch):
                core.parse_csv(row, "fundingRate")

    def test_unknown_dataset_rejected(self):
        with self.assertRaises(ValueError):
            core.parse_csv("a,b", "other")


class MetricsDedupTests(unittest.TestCase):
    def row(self, index, value="10"):
        return {"create_time": str(1605225600000 + index * 300000), "symbol": "BTCUSDT", "sum_open_interest": value}

    def test_576_rows_with_one_initial_exact_repeat_collapse_to_575(self):
        rows = [self.row(index) for index in range(575)]
        rows.insert(0, dict(rows[0]))
        result = core.deduplicate_metrics(rows)
        self.assertEqual(len(rows), 576)
        self.assertEqual(len(result["rows"]), 575)
        self.assertEqual(result["exact_duplicates_collapsed"], 1)
        self.assertEqual(result["status"], "OK")

    def test_conflicting_duplicate_quarantines_and_blocks(self):
        first = {"create_time": "2020-11-13 00:00:00", "symbol": "BTCUSDT", "sum_open_interest": "1"}
        second = {**first, "sum_open_interest": "2"}
        result = core.deduplicate_metrics([first, second])
        self.assertEqual(result["status"], "BLOCKED")
        self.assertEqual(len(result["quarantine"]), 2)
        self.assertEqual(result["rows"], ())

    def test_all_conflict_rows_quarantined_even_third_duplicate(self):
        first = {"create_time": "x", "symbol": "BTCUSDT", "value": "1"}
        second = {**first, "value": "2"}
        third = {**first, "value": "3"}
        self.assertEqual(len(core.deduplicate_metrics([first, second, third])["quarantine"]), 3)

    def test_missing_key_blocks_with_schema_error(self):
        with self.assertRaises(core.SchemaMismatch):
            core.deduplicate_metrics([{"symbol": "BTCUSDT"}])


class PriceAggregationTests(unittest.TestCase):
    def row(self, index):
        return {"open_time": index * 3600000, "open": str(index + 1), "high": str(index + 2), "low": str(index),
                "close": str(index + 1.5), "volume": "1.1", "quote_asset_volume": "2.2", "number_of_trades": "3",
                "taker_buy_base_asset_volume": "0.4", "taker_buy_quote_asset_volume": "0.8"}

    def test_exact_4h_aggregation_uses_decimal_and_ohlcv_rules(self):
        result = core.aggregate_ohlcv_1h([self.row(i) for i in range(4)], 4 * 3600000)
        self.assertEqual(len(result), 1)
        record = result[0]
        self.assertEqual(record["open"], Decimal("1"))
        self.assertEqual(record["close"], Decimal("4.5"))
        self.assertEqual(record["high"], Decimal("5"))
        self.assertEqual(record["low"], Decimal("0"))
        self.assertEqual(record["volume"], Decimal("4.4"))
        self.assertEqual(record["number_of_trades"], 12)

    def test_daily_aggregation_and_partial_bucket_dropped(self):
        result = core.aggregate_ohlcv_1h([self.row(i) for i in range(24)] + [self.row(24)], 24 * 3600000)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["open_time"], 0)

    def test_gap_drops_bucket_without_forward_fill(self):
        self.assertEqual(core.aggregate_ohlcv_1h([self.row(i) for i in (0, 1, 3)], 4 * 3600000), ())

    def test_rejects_duplicate_or_misaligned_hours_and_interval(self):
        with self.assertRaises(core.ArchiveError):
            core.aggregate_ohlcv_1h([self.row(0), self.row(0)], 4 * 3600000)
        bad = self.row(0)
        bad["open_time"] = 1
        with self.assertRaises(core.ArchiveError):
            core.aggregate_ohlcv_1h([bad], 4 * 3600000)
        with self.assertRaises(ValueError):
            core.aggregate_ohlcv_1h([], 3600000)


class MetricsAggregationTests(unittest.TestCase):
    def row(self, index):
        return {"create_time": index * 300000, "symbol": "BTCUSDT",
                **{field: str(index + 1) for field in core.METRICS_COLUMNS[2:]}}

    def test_5m_to_1h_4h_1d_counts_coverage_last_mean(self):
        for interval, count in ((3600000, 12), (4 * 3600000, 48), (24 * 3600000, 288)):
            result = core.aggregate_metrics_5m([self.row(i) for i in range(count)], interval)
            self.assertEqual(len(result), 1)
            record = result[0]
            self.assertEqual(record["sample_count"], count)
            self.assertEqual(record["expected_sample_count"], count)
            self.assertEqual(record["coverage_fraction"], Decimal(1))
            self.assertEqual(record["sum_open_interest_last"], Decimal(count))
            self.assertEqual(record["sum_open_interest_mean"], Decimal(count + 1) / Decimal(2))

    def test_incomplete_bucket_reports_coverage_no_fill(self):
        record = core.aggregate_metrics_5m([self.row(i) for i in range(10)], 3600000)[0]
        self.assertEqual(record["sample_count"], 10)
        self.assertEqual(record["expected_sample_count"], 12)
        self.assertEqual(record["coverage_fraction"], Decimal(10) / Decimal(12))

    def test_duplicate_metrics_must_be_deduped_first(self):
        with self.assertRaises(core.ArchiveError):
            core.aggregate_metrics_5m([self.row(0), self.row(0)], 3600000)


class FundingTests(unittest.TestCase):
    def test_funding_events_align_without_zero_fill(self):
        events = [{"calc_time": 1000, "funding_rate": "0.0001"}, {"calc_time": 9000, "funding_rate": "-0.0002"}]
        result = core.align_funding_to_candles(events, [0, 5000, 10000], 5000)
        self.assertEqual(result[0]["funding_event_count"], 1)
        self.assertEqual(result[0]["funding_rate"], Decimal("0.0001"))
        self.assertEqual(result[1]["funding_event_count"], 1)
        self.assertEqual(result[1]["funding_rate"], Decimal("-0.0002"))
        self.assertIsNone(result[2]["funding_rate"])
        self.assertEqual(result[2]["funding_event_count"], 0)

    def test_multiple_funding_events_preserved_in_order(self):
        result = core.align_funding_to_candles(
            [{"calc_time": 2000, "funding_rate": "0.1"}, {"calc_time": 1000, "funding_rate": "0.2"}], [0], 5000)
        self.assertEqual([item["funding_rate"] for item in result[0]["funding_events"]],
                         [Decimal("0.2"), Decimal("0.1")])


class ManifestGateTests(unittest.TestCase):
    def base(self):
        return {"schema_version": 1, "pipeline_version": "1.0", "generated_at_utc": "2026-12-18T00:00:00Z",
                "symbols": ["BTCUSDT"], "max_data_age_minutes": 120,
                "series": [{"symbol": "BTCUSDT", "status": "VERIFIED", "checksum_verified": True,
                            "source_zip_sha256": "a" * 64,
                            "last_closed_timestamp_ms": int(datetime(2026, 12, 18, tzinfo=timezone.utc).timestamp() * 1000),
                            "coverage_fraction": "1"}]}

    def test_current_gate(self):
        now = datetime(2026, 12, 18, 1, tzinfo=timezone.utc)
        self.assertEqual(core.validate_manifest(self.base(), now)["status"], "CURRENT")

    def test_stale_gate_compares_last_data_to_evaluation_clock(self):
        now = datetime(2026, 12, 18, 5, tzinfo=timezone.utc)
        self.assertEqual(core.validate_manifest(self.base(), now)["status"], "STALE")

    def test_degraded_gate_for_partial_pending_or_low_coverage(self):
        manifest = self.base()
        manifest["series"][0]["status"] = "PENDING_PUBLICATION"
        self.assertEqual(core.validate_manifest(manifest, datetime(2026, 12, 18, 1, tzinfo=timezone.utc))["status"], "DEGRADED")

    def test_blocked_gate_for_hash_schema_conflict_gap_and_future_timestamp(self):
        now = datetime(2026, 12, 18, 1, tzinfo=timezone.utc)
        patches = ({"checksum_verified": False, "source_zip_sha256": "a" * 64}, {"status": "SCHEMA_MISMATCH"},
                   {"duplicate_conflicts": 1}, {"unclassified_gaps": 1},
                   {"last_closed_timestamp_ms": int(datetime(2026, 12, 19, tzinfo=timezone.utc).timestamp() * 1000)})
        for patch in patches:
            manifest = self.base()
            manifest["series"][0].update(patch)
            self.assertEqual(core.validate_manifest(manifest, now)["status"], "BLOCKED")

    def test_blocked_gate_for_invalid_manifest_or_universe(self):
        now = datetime(2026, 12, 18, 1, tzinfo=timezone.utc)
        self.assertEqual(core.validate_manifest({}, now)["status"], "BLOCKED")
        manifest = self.base()
        manifest["symbols"] = ["DAMDUSDT"]
        self.assertEqual(core.validate_manifest(manifest, now)["status"], "BLOCKED")

    def test_naive_evaluation_clock_rejected(self):
        with self.assertRaises(ValueError):
            core.validate_manifest(self.base(), datetime(2026, 12, 18))


if __name__ == "__main__":
    unittest.main()
