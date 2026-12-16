import csv
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from data_quality import (
    find_missing_ranges,
    known_market_halt_ids_for_interval,
    quality,
)
from update_market_data import (
    FIELDS,
    SYMBOLS,
    format_status_row,
    read_existing,
    recover_gaps,
)


STEP = 3_600_000
HALT_START_MS = 1_679_657_280_000  # 2023-03-24 11:28:00 UTC
HALT_RESUME_MS = 1_679_666_400_000  # 2023-03-24 14:00:00 UTC
HALT_12_OPEN_MS = 1_679_659_200_000
HALT_13_OPEN_MS = 1_679_662_800_000
HALT_14_OPEN_MS = HALT_RESUME_MS
HALT_12_CLOSE_MS = 1_679_661_581_646

KNOWN_SPOT_HALT = {
    "id": "binance-spot-trading-halt-2023-03-24",
    "market": "Binance Spot",
    "symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"],
    "start_utc": "2023-03-24T11:28:00Z",
    "resume_utc": "2023-03-24T14:00:00Z",
}


def zero_volume_halt_candle() -> dict:
    row = candle(HALT_12_OPEN_MS, close_ms=HALT_12_CLOSE_MS, volume="0")
    row.update({
        "open": "100",
        "high": "100",
        "low": "100",
        "close": "100",
        "quote_asset_volume": "0",
        "number_of_trades": "0",
        "taker_buy_base_asset_volume": "0",
        "taker_buy_quote_asset_volume": "0",
    })
    return row


def candle(open_ms: int, *, close_ms: int | None = None, volume: str = "10") -> dict:
    if close_ms is None:
        close_ms = open_ms + STEP - 1
    return {
        "symbol": "BTCUSDT",
        "interval": "1h",
        "open_time_ms": str(open_ms),
        "open_time_utc": "2026-01-01T00:00:00+00:00",
        "open": "100",
        "high": "102",
        "low": "99",
        "close": "101",
        "volume": volume,
        "close_time_ms": str(close_ms),
        "close_time_utc": "2026-01-01T00:59:59.999000+00:00",
        "quote_asset_volume": "1000",
        "number_of_trades": "12",
        "taker_buy_base_asset_volume": "4",
        "taker_buy_quote_asset_volume": "400",
    }


class AssetCoverageTests(unittest.TestCase):
    def test_pipeline_supports_four_configured_spot_pairs(self):
        self.assertEqual(SYMBOLS, ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"])


class GapDetectionTests(unittest.TestCase):
    def test_no_gap_for_consecutive_rows(self):
        rows = [candle(0), candle(STEP), candle(2 * STEP)]
        self.assertEqual(find_missing_ranges(rows, STEP), [])

    def test_finds_one_missing_interval(self):
        rows = [candle(0), candle(2 * STEP)]
        self.assertEqual(find_missing_ranges(rows, STEP), [(STEP, STEP)])

    def test_coalesces_consecutive_missing_intervals(self):
        rows = [candle(0), candle(3 * STEP)]
        self.assertEqual(find_missing_ranges(rows, STEP), [(STEP, 2 * STEP)])

    def test_rejects_invalid_interval(self):
        with self.assertRaises(ValueError):
            find_missing_ranges([], 0)


class QualityTests(unittest.TestCase):
    def test_healthy_dataset(self):
        result = quality([candle(0), candle(STEP)], STEP)
        self.assertEqual(result["quality_status"], "HEALTHY")
        self.assertEqual(result["gaps_count"], 0)
        self.assertEqual(result["invalid_ohlc_count"], 0)

    def test_reports_gap_without_filling_it(self):
        result = quality([candle(0), candle(2 * STEP)], STEP)
        self.assertEqual(result["gaps_count"], 1)
        self.assertEqual(result["rows"], 2)
        self.assertEqual(result["quality_status"], "DEGRADED")

    def test_detects_invalid_ohlc(self):
        row = candle(0)
        row["high"] = "98"
        result = quality([row], STEP)
        self.assertEqual(result["invalid_ohlc_count"], 1)
        self.assertEqual(result["quality_status"], "DEGRADED")

    def test_detects_non_finite_values(self):
        row = candle(0)
        row["volume"] = "NaN"
        result = quality([row], STEP)
        self.assertEqual(result["invalid_values_count"], 1)

    def test_detects_negative_volume(self):
        row = candle(0, volume="-1")
        result = quality([row], STEP)
        self.assertEqual(result["invalid_values_count"], 1)

    def test_detects_taker_volume_larger_than_total(self):
        row = candle(0)
        row["taker_buy_base_asset_volume"] = "11"
        result = quality([row], STEP)
        self.assertEqual(result["invalid_values_count"], 1)

    def test_flags_short_close_interval_without_dropping_row(self):
        row = candle(0, close_ms=STEP // 2)
        result = quality([row], STEP)
        self.assertEqual(result["rows"], 1)
        self.assertEqual(result["close_time_anomalies_count"], 1)
        self.assertEqual(result["unexplained_close_time_anomalies_count"], 1)
        self.assertEqual(result["quality_status"], "DEGRADED")

    def test_flags_misaligned_open_timestamp(self):
        row = candle(1)
        result = quality([row], STEP)
        self.assertEqual(result["misaligned_timestamps_count"], 1)

    def test_freshness_is_current_when_latest_closed_candle_matches(self):
        result = quality([candle(0), candle(2 * STEP)], STEP, server_time_ms=3 * STEP)
        self.assertEqual(result["freshness_status"], "CURRENT")
        self.assertEqual(result["freshness_lag_ms"], 0)

    def test_freshness_marks_missing_latest_closed_candle_stale(self):
        result = quality([candle(0)], STEP, server_time_ms=3 * STEP)
        self.assertEqual(result["freshness_status"], "STALE")
        self.assertEqual(result["freshness_lag_ms"], 2 * STEP)
        self.assertEqual(result["quality_status"], "DEGRADED")

    def test_freshness_flags_future_candle(self):
        result = quality([candle(3 * STEP)], STEP, server_time_ms=3 * STEP)
        self.assertEqual(result["freshness_status"], "FUTURE")
        self.assertEqual(result["quality_status"], "DEGRADED")

    def test_duplicate_collapse_is_visible(self):
        result = quality([candle(0)], STEP, duplicate_rows_collapsed=1)
        self.assertEqual(result["duplicate_rows_collapsed"], 1)
        self.assertEqual(result["quality_status"], "DEGRADED")


class KnownMarketHaltTests(unittest.TestCase):
    def test_known_binance_spot_halt_classifies_gap_and_truncated_close(self):
        rows = [
            zero_volume_halt_candle(),
            candle(HALT_14_OPEN_MS),
        ]
        result = quality(
            rows,
            STEP,
            known_market_halts=[KNOWN_SPOT_HALT],
        )

        self.assertEqual(result["gaps_count"], 1)
        self.assertEqual(result["known_market_halt_gaps_count"], 1)
        self.assertEqual(result["unexplained_gaps_count"], 0)
        self.assertEqual(result["known_market_halt_close_time_anomalies_count"], 1)
        self.assertEqual(result["unexplained_close_time_anomalies_count"], 0)
        self.assertEqual(result["quality_status"], "KNOWN_MARKET_HALT")
        self.assertEqual(
            result["known_market_halt_ids"],
            ["binance-spot-trading-halt-2023-03-24"],
        )
        self.assertEqual(
            result["gap_examples"][0]["classification"],
            "KNOWN_MARKET_HALT",
        )

    def test_known_halt_does_not_mask_an_unexplained_gap(self):
        rows = [
            zero_volume_halt_candle(),
            candle(HALT_14_OPEN_MS + STEP),
        ]
        result = quality(
            rows,
            STEP,
            known_market_halts=[KNOWN_SPOT_HALT],
        )
        self.assertEqual(result["known_market_halt_gaps_count"], 1)
        self.assertEqual(result["unexplained_gaps_count"], 1)
        self.assertEqual(result["quality_status"], "DEGRADED")

    def test_halt_classification_requires_the_matching_symbol(self):
        event = {**KNOWN_SPOT_HALT, "symbols": ["ETHUSDT"]}
        self.assertEqual(
            known_market_halt_ids_for_interval(
                HALT_13_OPEN_MS, STEP, "BTCUSDT", [event]
            ),
            [],
        )

    def test_eth_and_xrp_have_matching_halt_candle_evidence(self):
        for symbol in ("ETHUSDT", "XRPUSDT"):
            rows = [zero_volume_halt_candle(), candle(HALT_14_OPEN_MS)]
            for row in rows:
                row["symbol"] = symbol
            result = quality(rows, STEP, known_market_halts=[KNOWN_SPOT_HALT])
            self.assertEqual(result["quality_status"], "KNOWN_MARKET_HALT")
            self.assertEqual(result["known_market_halt_gaps_count"], 1)
            self.assertEqual(result["known_market_halt_close_time_anomalies_count"], 1)
            self.assertEqual(result["unexplained_gaps_count"], 0)
            self.assertEqual(
                result["known_market_halt_ids"],
                ["binance-spot-trading-halt-2023-03-24"],
            )

    def test_shortened_close_outside_halt_remains_degraded(self):
        row = candle(0, close_ms=STEP // 2)
        result = quality(
            [row],
            STEP,
            known_market_halts=[KNOWN_SPOT_HALT],
        )
        self.assertEqual(result["known_market_halt_close_time_anomalies_count"], 0)
        self.assertEqual(result["unexplained_close_time_anomalies_count"], 1)
        self.assertEqual(result["quality_status"], "DEGRADED")


class RecoveryTests(unittest.TestCase):
    def test_does_not_retry_a_gap_covered_by_known_market_halt(self):
        rows = [zero_volume_halt_candle(), candle(HALT_14_OPEN_MS)]
        with patch("update_market_data.fetch_new") as fetch:
            recovered, attempts, skipped = recover_gaps(
                "https://example.invalid",
                "BTCUSDT",
                "1h",
                rows,
                HALT_RESUME_MS + STEP,
                [KNOWN_SPOT_HALT],
            )
        fetch.assert_not_called()
        self.assertEqual(recovered, [])
        self.assertEqual(attempts, [])
        self.assertEqual(skipped, 1)

    def test_unexplained_gap_is_still_retried(self):
        rows = [candle(0), candle(2 * STEP)]
        with patch("update_market_data.fetch_new", return_value=[]) as fetch:
            recovered, attempts, skipped = recover_gaps(
                "https://example.invalid",
                "BTCUSDT",
                "1h",
                rows,
                10 * STEP,
            )
        fetch.assert_called_once()
        self.assertEqual(recovered, [])
        self.assertEqual(len(attempts), 1)
        self.assertEqual(skipped, 0)


class ReportTests(unittest.TestCase):
    def test_status_row_has_twelve_cells_and_halt_columns(self):
        item = {
            "quality": {
                "rows": 10,
                "last_close_utc": "2026-01-01T00:59:59.999000+00:00",
                "freshness_status": "CURRENT",
                "gaps_count": 0,
                "known_market_halt_gaps_count": 0,
                "unexplained_gaps_count": 0,
                "invalid_ohlc_count": 0,
                "known_market_halt_close_time_anomalies_count": 0,
                "unexplained_close_time_anomalies_count": 0,
                "quality_status": "HEALTHY",
            },
            "recovered_rows_this_run": 2,
        }
        cells = [cell.strip() for cell in format_status_row("BTCUSDT_1h", item).strip("|").split("|")]
        self.assertEqual(len(cells), 12)
        self.assertEqual(cells[3], "CURRENT")
        self.assertEqual(cells[4], "0")
        self.assertEqual(cells[5], "0")
        self.assertEqual(cells[6], "0")
        self.assertEqual(cells[7], "2")


class ExistingCsvTests(unittest.TestCase):
    def test_reads_expected_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.csv"
            with path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=FIELDS)
                writer.writeheader()
                writer.writerow(candle(0))
            self.assertEqual(len(read_existing(path)), 1)

    def test_rejects_wrong_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.csv"
            path.write_text("symbol,open\nBTCUSDT,100\n", encoding="utf-8")
            with self.assertRaises(RuntimeError):
                read_existing(path)

    def test_rejects_invalid_timestamps(self):
        row = candle(0)
        row["open_time_ms"] = "not-a-timestamp"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.csv"
            with path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=FIELDS)
                writer.writeheader()
                writer.writerow(row)
            with self.assertRaises(RuntimeError):
                read_existing(path)


if __name__ == "__main__":
    unittest.main()
