import csv
import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from quant_engine import (
    ASSETS,
    REQUIRED_FIELDS,
    TIMEFRAMES,
    Candle,
    DataGateError,
    _latest_timeframe,
    _risk_plan,
    _segments,
    analyse,
    atr_wilder,
    ema,
    load_candles,
    rsi_wilder,
    validate_manifest_dataset,
    validate_runtime_freshness,
)


def make_candle(index, *, interval="1h", symbol="BTCUSDT", close=None, step_index=None):
    step = TIMEFRAMES[interval]
    position = index if step_index is None else step_index
    base_ms = 1_704_067_200_000
    open_ms = base_ms + position * step
    close_value = 100.0 + index * 0.05 if close is None else float(close)
    open_value = close_value - 0.01
    return Candle(
        symbol=symbol,
        interval=interval,
        open_time_ms=open_ms,
        open_time_utc=datetime.fromtimestamp(open_ms / 1000, timezone.utc).isoformat(),
        open=open_value,
        high=close_value + 0.10,
        low=close_value - 0.10,
        close=close_value,
        volume=10.0,
        close_time_ms=open_ms + step - 1,
        close_time_utc=datetime.fromtimestamp((open_ms + step - 1) / 1000, timezone.utc).isoformat(),
        number_of_trades=10,
    )


def csv_row(bar):
    step = TIMEFRAMES[bar.interval]
    return {
        "symbol": bar.symbol,
        "interval": bar.interval,
        "open_time_ms": str(bar.open_time_ms),
        "open_time_utc": bar.open_time_utc,
        "open": str(bar.open),
        "high": str(bar.high),
        "low": str(bar.low),
        "close": str(bar.close),
        "volume": str(bar.volume),
        "close_time_ms": str(bar.close_time_ms),
        "close_time_utc": bar.close_time_utc,
        "quote_asset_volume": "1000",
        "number_of_trades": str(bar.number_of_trades),
        "taker_buy_base_asset_volume": "5",
        "taker_buy_quote_asset_volume": "500",
    }


class IndicatorTests(unittest.TestCase):
    def test_ema_uses_sma_seed(self):
        self.assertEqual(ema([1, 2, 3, 4, 5], 3), [None, None, 2.0, 3.0, 4.0])

    def test_ema_rejects_zero_period(self):
        with self.assertRaises(ValueError):
            ema([1, 2, 3], 0)

    def test_rsi_flat_series_returns_50(self):
        result = rsi_wilder([100.0] * 16, 14)
        self.assertEqual(result[13], None)
        self.assertAlmostEqual(result[14], 50.0)

    def test_rsi_rising_and_falling_series(self):
        rising = rsi_wilder([float(x) for x in range(1, 17)], 14)
        falling = rsi_wilder([float(20 - x) for x in range(16)], 14)
        self.assertAlmostEqual(rising[14], 100.0)
        self.assertAlmostEqual(falling[14], 0.0)

    def test_atr_wilder_constant_range(self):
        bars = [make_candle(i) for i in range(20)]
        result = atr_wilder(bars, 14)
        self.assertIsNone(result[12])
        self.assertAlmostEqual(result[13], 0.20, places=8)

    def test_missing_interval_splits_indicator_segments(self):
        bars = [make_candle(i) for i in range(60)]
        bars.extend(make_candle(i + 61, step_index=i + 61) for i in range(30))
        groups = _segments(bars)
        self.assertEqual(len(groups), 2)
        with self.assertRaises(DataGateError):
            _latest_timeframe(bars, "1h")


class RiskPlanTests(unittest.TestCase):
    def test_stop_uses_maximum_of_atr_and_structure_distance(self):
        plan = _risk_plan(
            entry=100.0,
            atr=2.0,
            swing_low=98.0,
            account_equity=None,
            risk_pct=1.0,
        )
        self.assertAlmostEqual(plan["stop_loss_usdt"], 97.0)
        self.assertAlmostEqual(plan["take_profit_2r_usdt"], 106.0)
        self.assertEqual(plan["reward_to_risk"], 2.0)

    def test_position_sizing_respects_risk_budget_and_spot_equity_cap(self):
        plan = _risk_plan(
            entry=100.0,
            atr=2.0,
            swing_low=98.0,
            account_equity=100.0,
            risk_pct=1.0,
        )
        sizing = plan["sizing"]
        self.assertAlmostEqual(sizing["risk_budget_usdt"], 1.0)
        self.assertAlmostEqual(sizing["actual_price_risk_usdt"], 1.0)
        self.assertLessEqual(sizing["notional_usdt"], 100.0)

    def test_position_sizing_caps_notional_at_available_equity(self):
        plan = _risk_plan(
            entry=100.0,
            atr=0.1,
            swing_low=99.9,
            account_equity=100.0,
            risk_pct=1.0,
        )
        sizing = plan["sizing"]
        self.assertAlmostEqual(sizing["notional_usdt"], 100.0)
        self.assertTrue(sizing["notional_capped_at_100pct_equity"])
        self.assertLess(sizing["actual_equity_risk_pct"], 1.0)


class DataGateTests(unittest.TestCase):
    def _write_dataset(self, root, symbol, interval, count=70):
        history = root / "data" / "history"
        history.mkdir(parents=True, exist_ok=True)
        path = history / f"{symbol}_{interval}.csv"
        bars = [make_candle(i, interval=interval, symbol=symbol) for i in range(count)]
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=REQUIRED_FIELDS)
            writer.writeheader()
            writer.writerows(csv_row(bar) for bar in bars)
        return path, bars

    def test_load_candles_reads_valid_csv(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path, bars = self._write_dataset(root, "BTCUSDT", "1h")
            loaded = load_candles(path, "BTCUSDT", "1h")
            self.assertEqual(len(loaded), len(bars))
            self.assertEqual(loaded[-1].close, bars[-1].close)

    def test_load_candles_rejects_wrong_symbol(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path, _ = self._write_dataset(root, "ETHUSDT", "1h")
            with self.assertRaises(DataGateError):
                load_candles(path, "BTCUSDT", "1h")

    def test_manifest_hash_mismatch_blocks_analysis(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path, bars = self._write_dataset(root, "BTCUSDT", "1h")
            manifest = {
                "datasets": {
                    "BTCUSDT_1h": {
                        "sha256": "0" * 64,
                        "quality": {
                            "quality_status": "HEALTHY",
                            "freshness_status": "CURRENT",
                            "rows": len(bars),
                            "last_open_utc": bars[-1].open_time_utc,
                        },
                    }
                }
            }
            with self.assertRaisesRegex(DataGateError, "SHA-256"):
                validate_manifest_dataset(manifest, "BTCUSDT", "1h", path, bars)

    def test_degraded_dataset_is_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path, bars = self._write_dataset(root, "BTCUSDT", "1h")
            manifest = {
                "datasets": {
                    "BTCUSDT_1h": {
                        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                        "quality": {
                            "quality_status": "DEGRADED",
                            "freshness_status": "CURRENT",
                            "rows": len(bars),
                            "last_open_utc": bars[-1].open_time_utc,
                        },
                    }
                }
            }
            with self.assertRaisesRegex(DataGateError, "blocked quality"):
                validate_manifest_dataset(manifest, "BTCUSDT", "1h", path, bars)

    def _build_full_manifest(self, root, misalign_eth_1h=False):
        history = root / "data" / "history"
        history.mkdir(parents=True, exist_ok=True)
        datasets = {}
        for symbol in ASSETS:
            for interval in TIMEFRAMES:
                count = 71 if (misalign_eth_1h and symbol == "ETHUSDT" and interval == "1h") else 70
                path, bars = self._write_dataset(root, symbol, interval, count=count)
                datasets[f"{symbol}_{interval}"] = {
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                    "quality": {
                        "quality_status": "HEALTHY",
                        "freshness_status": "CURRENT",
                        "rows": len(bars),
                        "last_open_utc": bars[-1].open_time_utc,
                    },
                }
        last_close = datetime.fromisoformat(
            make_candle(69, interval="1h", symbol=ASSETS[0]).close_time_utc
        )
        generated_at = last_close + timedelta(minutes=1)
        now_utc = last_close + timedelta(minutes=10)
        manifest = {
            "market": "Binance Spot",
            "api_key_used": False,
            "trading_access_used": False,
            "generated_at_utc": generated_at.isoformat(),
            "binance_server_time_utc": generated_at.isoformat(),
            "datasets": datasets,
        }
        manifest_path = root / "data" / "manifest.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        return history, manifest_path, now_utc

    def test_full_analysis_requires_and_returns_all_four_assets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            history, manifest_path, now_utc = self._build_full_manifest(root)
            result = analyse(history, manifest_path, now_utc=now_utc)
            self.assertEqual(set(result["assets"]), set(ASSETS))
            self.assertEqual(len(result["source_validation"]), 4)
            self.assertIn("fees_slippage_included", result["methodology"])
            self.assertTrue(all(
                value["status"] == "NO_LONG_SETUP"
                for value in result["assets"].values()
            ))

    def test_full_analysis_blocks_cross_asset_timestamp_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            history, manifest_path, now_utc = self._build_full_manifest(root, misalign_eth_1h=True)
            with self.assertRaisesRegex(DataGateError, "not aligned"):
                analyse(history, manifest_path, now_utc=now_utc)

    def test_full_analysis_blocks_latest_candle_older_than_75_minutes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            history, manifest_path, now_utc = self._build_full_manifest(root)
            with self.assertRaisesRegex(DataGateError, "Snapshot is stale at analysis time"):
                analyse(history, manifest_path, now_utc=now_utc + timedelta(minutes=66))

    def test_runtime_freshness_accepts_exactly_75_minutes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bars_by_symbol = {}
            for symbol in ASSETS:
                _, bars = self._write_dataset(root, symbol, "1h")
                bars_by_symbol[symbol] = bars
            last_close = datetime.fromisoformat(bars_by_symbol[ASSETS[0]][-1].close_time_utc)
            now_utc = last_close + timedelta(minutes=75)
            manifest = {
                "generated_at_utc": (now_utc - timedelta(minutes=1)).isoformat(),
                "binance_server_time_utc": (now_utc - timedelta(minutes=1)).isoformat(),
            }
            result = validate_runtime_freshness(
                manifest, bars_by_symbol, now_utc=now_utc
            )
            self.assertEqual(result["status"], "CURRENT")
            self.assertEqual(result["data_age_minutes"], 75.0)

    def test_runtime_freshness_rejects_naive_manifest_timestamp(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bars_by_symbol = {}
            for symbol in ASSETS:
                _, bars = self._write_dataset(root, symbol, "1h")
                bars_by_symbol[symbol] = bars
            last_close = datetime.fromisoformat(bars_by_symbol[ASSETS[0]][-1].close_time_utc)
            now_utc = last_close + timedelta(minutes=10)
            manifest = {
                "generated_at_utc": now_utc.replace(tzinfo=None).isoformat(),
                "binance_server_time_utc": now_utc.isoformat(),
            }
            with self.assertRaisesRegex(DataGateError, "explicit UTC offset"):
                validate_runtime_freshness(manifest, bars_by_symbol, now_utc=now_utc)

    def test_loader_checks_iso_timestamps_against_epoch_milliseconds(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path, _ = self._write_dataset(root, "BTCUSDT", "1h")
            text = path.read_text(encoding="utf-8")
            text = text.replace("2024-01-01T00:00:00+00:00", "2024-01-01T00:01:00+00:00", 1)
            path.write_text(text, encoding="utf-8")
            with self.assertRaisesRegex(DataGateError, "does not match"):
                load_candles(path, "BTCUSDT", "1h")


if __name__ == "__main__":
    unittest.main()
