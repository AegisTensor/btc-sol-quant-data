from __future__ import annotations

import hashlib
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import usdm_archive_core as core


BASE = 1577836800000  # 2020-01-01T00:00:00Z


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
        cases = [
            ("other", "daily", "1h"), ("metrics", "monthly", None),
            ("fundingRate", "daily", None), ("metrics", "daily", "1h"),
            ("klines", "weekly", "1h"),
        ]
        for dataset, period, interval in cases:
            with self.assertRaises(ValueError):
                core.archive_key("BTCUSDT", dataset, period, date.today(), interval)


class ChecksumTests(unittest.TestCase):
    def test_parse_single_hash_and_named_sidecar(self):
        digest = "a" * 64
        self.assertEqual(core.parse_checksum(digest + "  file.zip\n", "file.zip"), digest)
        self.assertEqual(core.parse_checksum(digest + "\n"), digest)

    def test_checksum_case_and_filename_match(self):
        digest = "ABCDEF0123456789" * 4
        self.assertEqual(core.parse_checksum(digest + " *archive.zip", "archive.zip"), digest.lower())

    def test_rejects_bad_empty_mismatch_or_ambiguous_sidecar(self):
        values = (
            "", "not a hash", "a" * 63,
            "a" * 64 + " a.zip\n" + "b" * 64 + " b.zip\n",
        )
        for value in values:
            with self.assertRaises(core.ArchiveError):
                core.parse_checksum(value, "missing.zip" if "\n" in value else None)
        with self.assertRaises(core.ArchiveError):
            core.parse_checksum("a" * 64 + " actual.zip", "other.zip")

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
        self.assertEqual(core.normalize_timestamp("2019-01-01T00:00:00Z"), 1546300800000)
        self.assertEqual(core.normalize_timestamp("2100-01-01T00:00:00Z"), 4102444800000)

    def test_metadata_clock_formatter_emits_milliseconds_without_relaxing_data_precision(self):
        value = datetime(2026, 12, 23, 2, 34, 14, 851621, tzinfo=timezone.utc)
        formatted = core.format_metadata_timestamp(value)
        self.assertEqual(formatted, "2026-12-23T02:34:14.851+00:00")
        self.assertEqual(core.normalize_timestamp(formatted), 1797993254851)
        with self.assertRaises(ValueError):
            core.normalize_timestamp("2026-12-23T02:34:14.851621+00:00")

    def test_rejects_sub_millisecond_iso_precision(self):
        for value in (
            "2024-01-01T00:00:00.000001Z",
            "2024-01-01T00:00:00.123456+00:00",
            "2024-01-01 00:00:00.000999",
            "2024-01-01T00:00:00.0000001Z",
            "2024-01-01T00:00:00.1230001Z",
        ):
            with self.assertRaises(ValueError):
                core.normalize_timestamp(value)

    def test_rejects_wrong_epoch_units_and_out_of_range_values(self):
        for value, unit in (
            (1, "us"), ("bad", "ms"), (None, "ms"), (True, "ms"),
            (1.25, "ms"), (-1, "ms"),
            (1700000000, "ms"),       # seconds accidentally interpreted as ms
            (1700000000000, "s"),     # milliseconds accidentally interpreted as seconds
            (1514764799999, "ms"),    # before 2019-01-01
            (4102444800001, "ms"),    # after 2100-01-01
        ):
            with self.assertRaises(ValueError):
                core.normalize_timestamp(value, unit)

    def test_iso_range_is_checked_after_timezone_normalization(self):
        with self.assertRaises(ValueError):
            core.normalize_timestamp("2018-12-31T23:59:59Z")
        with self.assertRaises(ValueError):
            core.normalize_timestamp("2100-01-01T00:00:00.001Z")


class CSVParserTests(unittest.TestCase):
    def test_real_metrics_fixture_from_inventory(self):
        text = (
            "create_time,symbol,sum_open_interest,sum_open_interest_value,"
            "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
            "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
            "2020-11-13 00:00:00,BTCUSDT,43229.52600000,706167409.22684435,"
            "1.21288875,1.13636781,1.34682655,1.78248632\n"
        )
        parsed = core.parse_csv(text, "metrics")
        self.assertTrue(parsed.header_present)
        self.assertEqual(parsed.rows[0]["create_time"], "2020-11-13 00:00:00")
        self.assertEqual(parsed.rows[0]["sum_open_interest"], "43229.52600000")
        self.assertEqual(parsed.rows[0]["sum_taker_long_short_vol_ratio"], "1.78248632")

    def test_real_funding_fixture_from_inventory_has_no_symbol_column(self):
        text = (
            "calc_time,funding_interval_hours,last_funding_rate\n"
            "1793491200000,8,0.00010000\n"
        )
        parsed = core.parse_csv(text, "fundingRate", symbol="BTCUSDT")
        self.assertTrue(parsed.header_present)
        self.assertEqual(parsed.symbol, "BTCUSDT")
        self.assertEqual(parsed.columns, core.FUNDING_COLUMNS)
        self.assertEqual(
            parsed.rows[0],
            {
                "calc_time": "1793491200000",
                "funding_interval_hours": "8",
                "last_funding_rate": "0.00010000",
            },
        )
        self.assertNotIn("symbol", parsed.rows[0])

    def test_funding_positional_three_columns_is_contextual(self):
        parsed = core.parse_csv("1793491200000,8,0.00010000\n", "fundingRate", symbol="ETHUSDT")
        self.assertFalse(parsed.header_present)
        self.assertEqual(parsed.symbol, "ETHUSDT")
        self.assertNotIn("symbol", parsed.rows[0])

    def test_real_kline_fixture_without_header(self):
        row = (
            "1577836800000,7189.43,7190.52,7170.15,7171.55,2449.049,"
            "1577840399999,17576424.43970,3688,996.198,7149370.76353,0"
        )
        parsed = core.parse_csv(row, "klines")
        self.assertFalse(parsed.header_present)
        self.assertEqual(parsed.rows[0]["open_time"], "1577836800000")
        self.assertEqual(parsed.rows[0]["number_of_trades"], "3688")

    def test_real_mark_price_fixture_without_header(self):
        row = (
            "1577836800000,7195.36581933,7195.36581933,7175.82766909,"
            "7176.60076074,0,1577840399999,0,3600,0,0,0"
        )
        parsed = core.parse_csv(row, "markPriceKlines")
        self.assertFalse(parsed.header_present)
        self.assertEqual(parsed.rows[0]["high"], "7195.36581933")
        self.assertEqual(parsed.rows[0]["number_of_trades"], "3600")

    def test_real_premium_index_fixture_without_header(self):
        row = "1577836800000,0,0,0,0,0,1577840399999,0,60,0,0,0"
        parsed = core.parse_csv(row, "premiumIndexKlines")
        self.assertFalse(parsed.header_present)
        self.assertEqual(parsed.rows[0]["number_of_trades"], "60")

    def test_kline_header_accepts_binance_names_and_aliases(self):
        header = (
            "open_time,open,high,low,close,volume,close_time,quote_volume,"
            "count,taker_buy_volume,taker_buy_quote_volume,ignore"
        )
        row = (
            "1577836800000,7189.43,7190.52,7170.15,7171.55,2449.049,"
            "1577840399999,17576424.43970,3688,996.198,7149370.76353,0"
        )
        parsed = core.parse_csv(header + "\n" + row, "klines")
        self.assertTrue(parsed.header_present)
        self.assertEqual(parsed.columns, core.KLINE_COLUMNS)
        self.assertEqual(parsed.rows[0]["quote_asset_volume"], "17576424.43970")
        self.assertEqual(parsed.rows[0]["number_of_trades"], "3688")
        self.assertEqual(parsed.rows[0]["taker_buy_base_asset_volume"], "996.198")

    def test_kline_header_accepts_canonical_names_too(self):
        row = (
            "1577836800000,7189.43,7190.52,7170.15,7171.55,2449.049,"
            "1577840399999,17576424.43970,3688,996.198,7149370.76353,0"
        )
        parsed = core.parse_csv(",".join(core.KLINE_COLUMNS) + "\n" + row, "klines")
        self.assertTrue(parsed.header_present)
        self.assertEqual(parsed.rows[0]["quote_asset_volume"], "17576424.43970")

    def test_kline_unknown_header_or_wrong_width_is_schema_mismatch(self):
        row = (
            "1577836800000,7189.43,7190.52,7170.15,7171.55,2449.049,"
            "1577840399999,17576424.43970,3688,996.198,7149370.76353,0"
        )
        invalid_header = (
            "open_time,open,high,low,close,volume,close_time,quote_volume,"
            "bad_count,taker_buy_volume,taker_buy_quote_volume,ignore"
        )
        for text in (
            invalid_header + "\n" + row,
            "open_time,open,high,low,close,volume,close_time,quote_volume\n" + row,
            "1,2,3",
        ):
            with self.assertRaises(core.SchemaMismatch):
                core.parse_csv(text, "klines")

    def test_headered_kline_non_numeric_row_is_never_value_error(self):
        invalid_header = "not_a_header,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore"
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(invalid_header, "klines")

    def test_kline_timestamp_or_value_mismatch_is_schema_mismatch(self):
        row = "2018-01-01,1,2,0.5,1.5,10,1577840399999,100,5,4,40,0"
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(row, "klines")
        invalid = "1577836800000,not-a-decimal,2,0.5,1.5,10,1577840399999,100,5,4,40,0"
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(invalid, "markPriceKlines")

    def test_metrics_header_or_column_count_mismatch_is_schema_mismatch(self):
        row = "2020-11-13 00:00:00,BTCUSDT,1,2,3,4,5,6"
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv(row, "metrics")
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv("wrong,header,names,here,1,2,3,4\n" + row, "metrics")

    def test_funding_header_and_row_mismatch_is_schema_mismatch(self):
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv("calc_time,symbol,funding_rate\n1793491200000,8,0.0001", "fundingRate")
        with self.assertRaises(core.SchemaMismatch):
            core.parse_csv("1793491200000,8", "fundingRate")

    def test_unknown_dataset_rejected(self):
        with self.assertRaises(ValueError):
            core.parse_csv("a,b", "other")


def metrics_2022_03_01_fixture():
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


class MetricsNullabilityTests(unittest.TestCase):
    def test_2022_03_exact_288_row_fixture_parses_optional_empty_cells_as_null(self):
        parsed = core.parse_csv(metrics_2022_03_01_fixture(), "metrics")
        self.assertEqual(len(parsed.rows), 288)
        for field in (
            "count_toptrader_long_short_ratio",
            "sum_toptrader_long_short_ratio",
            "sum_taker_long_short_vol_ratio",
        ):
            self.assertTrue(all(row[field] is None for row in parsed.rows))
        self.assertEqual(parsed.rows[0]["sum_open_interest"], "123.4500")
        self.assertEqual(parsed.rows[0]["sum_open_interest_value"], "456789.1200")
        self.assertEqual(parsed.rows[0]["count_long_short_ratio"], "1.2500")

        profile = core.metrics_column_profile(parsed.rows)
        self.assertEqual(profile["column_profile_row_count"], 288)
        self.assertEqual(profile["column_fill_counts"]["count_toptrader_long_short_ratio"], 0)
        self.assertEqual(profile["column_fill_counts"]["sum_toptrader_long_short_ratio"], 0)
        self.assertEqual(profile["column_fill_counts"]["sum_taker_long_short_vol_ratio"], 0)
        self.assertEqual(profile["column_status"]["count_toptrader_long_short_ratio"], "EMPTY")
        self.assertEqual(profile["column_status"]["count_long_short_ratio"], "FULL")
        self.assertEqual(profile["column_availability"]["sum_taker_long_short_vol_ratio"], "UNAVAILABLE")

    def test_required_metrics_values_cannot_be_empty(self):
        header = ",".join(core.METRICS_COLUMNS)
        row = "2022-03-01 00:00:00,BTCUSDT,,456,1,1,1,1"
        with self.assertRaisesRegex(core.SchemaMismatch, "required metrics field sum_open_interest is empty"):
            core.parse_csv(header + "\n" + row + "\n", "metrics")
        row = "2022-03-01 00:00:00,BTCUSDT,123,,1,1,1,1"
        with self.assertRaisesRegex(core.SchemaMismatch, "required metrics field sum_open_interest_value is empty"):
            core.parse_csv(header + "\n" + row + "\n", "metrics")


class MetricsDedupTests(unittest.TestCase):
    def row(self, index, value="10"):
        return {
            "create_time": str(1605225600000 + index * 300000),
            "symbol": "BTCUSDT",
            "sum_open_interest": value,
        }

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

    def test_null_values_compare_equal_for_exact_duplicate_detection(self):
        first = {
            "create_time": "2022-03-01 00:00:00", "symbol": "BTCUSDT",
            "sum_open_interest": "1", "sum_open_interest_value": "2",
            "count_toptrader_long_short_ratio": None,
        }
        result = core.deduplicate_metrics([first, dict(first)])
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["exact_duplicates_collapsed"], 1)
        conflict = {**first, "count_toptrader_long_short_ratio": "0.5"}
        blocked = core.deduplicate_metrics([first, conflict])
        self.assertEqual(blocked["status"], "BLOCKED")
        self.assertEqual(len(blocked["quarantine"]), 2)


class PriceAggregationTests(unittest.TestCase):
    def row(self, index):
        timestamp = BASE + index * 3_600_000
        return {
            "open_time": timestamp,
            "open": str(index + 1),
            "high": str(index + 2),
            "low": str(index),
            "close": str(index + 1.5),
            "volume": "1.1",
            "quote_asset_volume": "2.2",
            "number_of_trades": "3",
            "taker_buy_base_asset_volume": "0.4",
            "taker_buy_quote_asset_volume": "0.8",
        }

    def test_exact_4h_aggregation_for_klines_sums_volume_and_trades(self):
        result, discarded = core.aggregate_ohlcv_1h(
            [self.row(i) for i in range(4)], 4 * 3_600_000, "klines"
        )
        self.assertEqual(discarded, ())
        self.assertEqual(len(result), 1)
        record = result[0]
        self.assertEqual(record["open"], Decimal("1"))
        self.assertEqual(record["close"], Decimal("4.5"))
        self.assertEqual(record["high"], Decimal("5"))
        self.assertEqual(record["low"], Decimal("0"))
        self.assertEqual(record["volume"], Decimal("4.4"))
        self.assertEqual(record["number_of_trades"], 12)
        self.assertEqual(record["taker_buy_base_asset_volume"], Decimal("1.6"))

    def test_mark_and_premium_aggregate_only_ohlc_not_constant_fields(self):
        source = [self.row(i) for i in range(4)]
        for dataset in ("markPriceKlines", "premiumIndexKlines", "indexPriceKlines"):
            result, discarded = core.aggregate_ohlcv_1h(source, 4 * 3_600_000, dataset)
            self.assertEqual(discarded, ())
            self.assertEqual(len(result), 1)
            self.assertEqual(
                set(result[0]),
                {"open_time", "close_time", "open", "high", "low", "close"},
            )
            self.assertNotIn("volume", result[0])
            self.assertNotIn("number_of_trades", result[0])

    def test_daily_aggregation_and_partial_bucket_returns_discarded_open_time(self):
        result, discarded = core.aggregate_ohlcv_1h(
            [self.row(i) for i in range(24)] + [self.row(24)], 24 * 3_600_000, "klines"
        )
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["open_time"], BASE)
        self.assertEqual(len(discarded), 1)
        self.assertEqual(discarded[0]["open_time"], BASE + 24 * 3_600_000)
        self.assertEqual(discarded[0]["reason"], "INCOMPLETE_BUCKET")
        self.assertEqual(len(discarded[0]["missing_open_times"]), 23)

    def test_gap_drops_bucket_and_reports_missing_hour(self):
        result, discarded = core.aggregate_ohlcv_1h(
            [self.row(i) for i in (0, 1, 3)], 4 * 3_600_000, "klines"
        )
        self.assertEqual(result, ())
        self.assertEqual(len(discarded), 1)
        self.assertEqual(discarded[0]["open_time"], BASE)
        self.assertEqual(discarded[0]["missing_open_times"], (BASE + 2 * 3_600_000,))

    def test_rejects_duplicate_or_misaligned_hours_and_interval(self):
        with self.assertRaises(core.ArchiveError):
            core.aggregate_ohlcv_1h([self.row(0), self.row(0)], 4 * 3_600_000, "klines")
        bad = self.row(0)
        bad["open_time"] = BASE + 1
        with self.assertRaises(core.ArchiveError):
            core.aggregate_ohlcv_1h([bad], 4 * 3_600_000, "klines")
        with self.assertRaises(ValueError):
            core.aggregate_ohlcv_1h([], 3_600_000, "klines")


class MetricsAggregationTests(unittest.TestCase):
    def row(self, index):
        return {
            "create_time": BASE + index * 300_000,
            "symbol": "BTCUSDT",
            **{field: str(index + 1) for field in core.METRICS_COLUMNS[2:]},
        }

    def test_5m_to_1h_4h_1d_counts_coverage_last_mean(self):
        for interval, count in ((3_600_000, 12), (4 * 3_600_000, 48), (24 * 3_600_000, 288)):
            result, discarded = core.aggregate_metrics_5m(
                [self.row(i) for i in range(count)], interval
            )
            self.assertEqual(discarded, ())
            self.assertEqual(len(result), 1)
            record = result[0]
            self.assertEqual(record["sample_count"], count)
            self.assertEqual(record["expected_sample_count"], count)
            self.assertEqual(record["coverage_fraction"], Decimal(1))
            self.assertTrue(record["bucket_complete"])
            self.assertEqual(record["sum_open_interest_last"], Decimal(count))
            self.assertEqual(record["sum_open_interest_mean"], Decimal(count + 1) / Decimal(2))

    def test_incomplete_metrics_bucket_is_retained_with_coverage(self):
        result, discarded = core.aggregate_metrics_5m([self.row(i) for i in range(10)], 3_600_000)
        record = result[0]
        self.assertEqual(record["sample_count"], 10)
        self.assertEqual(record["expected_sample_count"], 12)
        self.assertEqual(record["coverage_fraction"], Decimal(10) / Decimal(12))
        self.assertFalse(record["bucket_complete"])
        self.assertEqual(discarded, ())

    def test_duplicate_metrics_must_be_deduped_first(self):
        with self.assertRaises(core.ArchiveError):
            core.aggregate_metrics_5m([self.row(0), self.row(0)], 3_600_000)

    def test_nulls_are_skipped_and_each_column_gets_its_own_coverage(self):
        rows = []
        for index in range(12):
            row = self.row(index)
            row["count_toptrader_long_short_ratio"] = None
            row["sum_toptrader_long_short_ratio"] = str(index / 10) if index in (1, 5) else None
            row["sum_taker_long_short_vol_ratio"] = None
            rows.append(row)
        result, discarded = core.aggregate_metrics_5m(rows, 3_600_000)
        self.assertEqual(discarded, ())
        record = result[0]
        self.assertEqual(record["sample_count"], 12)
        self.assertEqual(record["coverage_fraction"], Decimal(1))
        self.assertIsNone(record["count_toptrader_long_short_ratio_last"])
        self.assertIsNone(record["count_toptrader_long_short_ratio_mean"])
        self.assertEqual(record["count_toptrader_long_short_ratio_sample_count"], 0)
        self.assertEqual(record["count_toptrader_long_short_ratio_coverage_fraction"], Decimal(0))
        self.assertEqual(record["sum_toptrader_long_short_ratio_last"], Decimal("0.5"))
        self.assertEqual(record["sum_toptrader_long_short_ratio_mean"], Decimal("0.3"))
        self.assertEqual(record["sum_toptrader_long_short_ratio_sample_count"], 2)
        self.assertEqual(record["sum_toptrader_long_short_ratio_coverage_fraction"], Decimal(2) / Decimal(12))
        self.assertIsNone(record["sum_taker_long_short_vol_ratio_mean"])
        self.assertEqual(record["sum_taker_long_short_vol_ratio_coverage_fraction"], Decimal(0))


class FundingTests(unittest.TestCase):
    def test_funding_events_align_using_real_field_names_and_keep_interval_hours(self):
        events = [
            {
                "calc_time": 1793491200000,
                "funding_interval_hours": "8",
                "last_funding_rate": "0.00010000",
            }
        ]
        result = core.align_funding_to_candles(
            events, [1793491200000, 1793491200000 + 8 * 3_600_000],
            8 * 3_600_000, symbol="BTCUSDT",
        )
        self.assertEqual(result[0]["last_funding_rate"], Decimal("0.00010000"))
        self.assertEqual(result[0]["funding_interval_hours"], Decimal("8"))
        self.assertEqual(result[0]["symbol"], "BTCUSDT")
        self.assertEqual(result[0]["funding_event_count"], 1)
        self.assertIsNone(result[1]["last_funding_rate"])
        self.assertIsNone(result[1]["funding_interval_hours"])
        self.assertEqual(result[1]["funding_event_count"], 0)

    def test_multiple_funding_events_preserved_in_timestamp_order(self):
        base = 1793491200000
        result = core.align_funding_to_candles(
            [
                {"calc_time": base + 2000, "funding_interval_hours": 4, "last_funding_rate": "0.1"},
                {"calc_time": base + 1000, "funding_interval_hours": 8, "last_funding_rate": "0.2"},
            ],
            [base], 5000,
        )
        self.assertEqual(
            [item["last_funding_rate"] for item in result[0]["funding_events"]],
            [Decimal("0.2"), Decimal("0.1")],
        )
        self.assertEqual(result[0]["funding_interval_hours"], Decimal("4"))


class ManifestGateTests(unittest.TestCase):
    def base(self):
        return {
            "schema_version": 1,
            "pipeline_version": "1.0",
            "generated_at_utc": "2026-12-18T00:00:00Z",
            "symbols": ["BTCUSDT"],
            "max_data_age_minutes": 120,
            "series": [{
                "symbol": "BTCUSDT",
                "status": "VERIFIED",
                "checksum_verified": True,
                "source_zip_sha256": "a" * 64,
                "last_closed_timestamp_ms": int(datetime(2026, 12, 18, tzinfo=timezone.utc).timestamp() * 1000),
                "coverage_fraction": "1",
            }],
        }

    def test_current_gate(self):
        manifest = self.base()
        manifest["requested_range"] = {"from": "2026-11", "to": "2026-11"}
        now = datetime(2026, 12, 18, 1, tzinfo=timezone.utc)
        self.assertEqual(core.validate_manifest(manifest, now)["status"], "CURRENT")

    def test_stale_gate_compares_last_data_to_evaluation_clock(self):
        manifest = self.base()
        manifest["requested_range"] = {"from": "2026-11", "to": "2026-11"}
        now = datetime(2026, 12, 18, 5, tzinfo=timezone.utc)
        result = core.validate_manifest(manifest, now)
        self.assertTrue(result["range_reaches_latest_publishable_month"])
        self.assertEqual(result["status"], "STALE")

    def test_missing_range_does_not_claim_stale_without_freshness_scope(self):
        manifest = self.base()
        now = datetime(2026, 12, 18, 5, tzinfo=timezone.utc)
        result = core.validate_manifest(manifest, now)
        self.assertFalse(result["range_reaches_latest_publishable_month"])
        self.assertEqual(result["status"], "DEGRADED")
        self.assertIn(
            "staleness_not_classified_without_range_reaching_latest_publishable_month",
            result["warnings"],
        )

    def test_historical_range_is_not_stale_and_retains_classified_gap_warnings(self):
        manifest = self.base()
        manifest["requested_range"] = {"from": "2023-01", "to": "2023-03"}
        manifest["series"][0]["last_closed_timestamp_ms"] = int(
            datetime(2023, 3, 31, 23, tzinfo=timezone.utc).timestamp() * 1000
        )
        manifest["series"][0]["status"] = "DEGRADED"
        manifest["series"][0]["known_gap_count"] = 2
        now = datetime(2026, 12, 23, 2, 34, 14, 851621, tzinfo=timezone.utc)
        result = core.validate_manifest(manifest, now)
        self.assertEqual(result["status"], "HISTORICAL_RANGE_COMPLETE")
        self.assertFalse(result["errors"])
        self.assertEqual(result["latest_publishable_month"], "2026-11")
        self.assertTrue(result["is_historical_range"])
        self.assertTrue(any(
            item.startswith("historical_range_ends_before_latest_publishable_month:")
            for item in result["warnings"]
        ))
        self.assertIn("historical_range_age_is_not_a_staleness_failure", result["warnings"])
        self.assertIn("historical_range_series_0_degraded", result["warnings"])
        self.assertIn("historical_range_series_0_known_gaps:2", result["warnings"])
        self.assertIn("HISTORICAL_RANGE_COMPLETE", result["status_descriptions"])

    def test_stale_still_applies_when_range_reaches_latest_publishable_month(self):
        manifest = self.base()
        manifest["requested_range"] = {"from": "2023-01", "to": "2026-11"}
        manifest["series"][0]["last_closed_timestamp_ms"] = int(
            datetime(2023, 3, 31, 23, tzinfo=timezone.utc).timestamp() * 1000
        )
        now = datetime(2026, 12, 23, 2, 34, 14, 851621, tzinfo=timezone.utc)
        result = core.validate_manifest(manifest, now)
        self.assertEqual(result["latest_publishable_month"], "2026-11")
        self.assertFalse(result["is_historical_range"])
        self.assertEqual(result["status"], "STALE")

    def test_degraded_gate_for_partial_pending_or_low_coverage(self):
        manifest = self.base()
        manifest["series"][0]["status"] = "PENDING_PUBLICATION"
        self.assertEqual(
            core.validate_manifest(manifest, datetime(2026, 12, 18, 1, tzinfo=timezone.utc))["status"],
            "DEGRADED",
        )

    def test_blocked_gate_for_hash_schema_conflict_gap_and_future_timestamp(self):
        now = datetime(2026, 12, 18, 1, tzinfo=timezone.utc)
        patches = (
            {"checksum_verified": False, "source_zip_sha256": "a" * 64},
            {"status": "SCHEMA_MISMATCH"},
            {"duplicate_conflicts": 1},
            {"unclassified_gaps": 1},
            {"last_closed_timestamp_ms": int(datetime(2026, 12, 19, tzinfo=timezone.utc).timestamp() * 1000)},
        )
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

    def test_empty_metrics_columns_are_unavailable_warnings_not_ingestion_blockers(self):
        manifest = self.base()
        manifest["series"][0]["column_status"] = {
            "sum_open_interest": "FULL",
            "count_toptrader_long_short_ratio": "EMPTY",
        }
        manifest["series"][0]["column_availability"] = {
            "sum_open_interest": "FULL",
            "count_toptrader_long_short_ratio": "UNAVAILABLE",
        }
        manifest["requested_range"] = {"from": "2026-11", "to": "2026-11"}
        result = core.validate_manifest(
            manifest, datetime(2026, 12, 18, 1, tzinfo=timezone.utc)
        )
        self.assertEqual(result["status"], "CURRENT")
        self.assertEqual(result["errors"], [])
        self.assertIn(
            "series_0_column_count_toptrader_long_short_ratio_unavailable",
            result["warnings"],
        )


if __name__ == "__main__":
    unittest.main()
