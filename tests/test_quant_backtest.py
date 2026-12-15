from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

import quant_backtest as qb  # noqa: E402
import quant_engine as qe  # noqa: E402


BASE_MS = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)


def make_bar(
    index: int,
    open_price: float = 100.0,
    high: float | None = None,
    low: float | None = None,
    close: float | None = None,
    interval: str = "1h",
    symbol: str = "BTCUSDT",
) -> qe.Candle:
    step = qe.TIMEFRAMES[interval]
    o = open_price
    c = close if close is not None else o
    h = high if high is not None else max(o, c) + 0.2
    l = low if low is not None else min(o, c) - 0.2
    open_ms = BASE_MS + index * step
    close_ms = open_ms + step - 1
    return qe.Candle(
        symbol=symbol,
        interval=interval,
        open_time_ms=open_ms,
        open_time_utc=datetime.fromtimestamp(open_ms / 1000, timezone.utc).isoformat(),
        open=o,
        high=h,
        low=l,
        close=c,
        volume=10.0,
        close_time_ms=close_ms,
        close_time_utc=datetime.fromtimestamp(close_ms / 1000, timezone.utc).isoformat(),
        number_of_trades=10,
    )


class TimelineTests(unittest.TestCase):
    def test_indicators_reset_and_wait_for_50_contiguous_bars(self):
        bars = [
            make_bar(i, open_price=100 + i * 0.1, close=100 + i * 0.1)
            for i in range(55)
        ]
        values = qb._indicator_timeline(bars)
        self.assertIsNone(values[48])
        self.assertTrue(values[49]["ready"])
        self.assertTrue(values[54]["ready"])

    def test_indicators_restart_after_a_missing_hour(self):
        first = [
            make_bar(i, open_price=100 + i * 0.1, close=100 + i * 0.1)
            for i in range(55)
        ]
        second = [
            make_bar(i + 56, open_price=120 + i * 0.1, close=120 + i * 0.1)
            for i in range(55)
        ]
        values = qb._indicator_timeline(first + second)
        second_start = len(first)
        self.assertIsNone(values[second_start + 48])
        self.assertTrue(values[second_start + 49]["ready"])

    def test_signal_before_oos_start_is_not_entered(self):
        bars = [
            make_bar(0, open_price=100.0, close=100.0),
            make_bar(1, open_price=100.0, high=104.0, low=99.5, close=103.0),
            make_bar(2, open_price=103.0, high=104.0, low=102.5, close=103.0),
        ]
        stats = [
            {"atr14": 1.0, "swing_low10": 99.0},
            None,
            None,
        ]
        result = qb._simulate_one(
            symbol="BTCUSDT",
            strategy="momentum",
            bars=bars,
            stats=stats,
            signals=[True, False, False],
            initial_equity=10_000.0,
            risk_pct=1.0,
            fee_bps_per_side=10.0,
            half_spread_bps=2.0,
            slippage_bps_per_side=3.0,
            signal_start_ms=bars[0].close_time_ms + 1,
        )
        self.assertEqual(result["trades"], [])
        self.assertIsNone(result["open_position"])

    def test_future_bars_do_not_change_prior_indicator_snapshots(self):
        prefix = [
            make_bar(i, open_price=100 + i * 0.1, close=100 + i * 0.1)
            for i in range(70)
        ]
        extended = prefix + [
            make_bar(i, open_price=120 + i * 0.2, close=120 + i * 0.2)
            for i in range(70, 75)
        ]
        before = qb._indicator_timeline(prefix)
        after = qb._indicator_timeline(extended)
        self.assertEqual(before[-1], after[len(prefix) - 1])

    def test_higher_timeframe_mapping_uses_only_closed_candles(self):
        one_hour = [make_bar(i, interval="1h") for i in range(6)]
        four_hour = [make_bar(i, interval="4h") for i in range(2)]
        indices = qb._asof_indices(one_hour, four_hour)
        self.assertEqual(indices[:3], [-1, -1, -1])
        self.assertEqual(indices[3], 0)
        self.assertEqual(indices[4], 0)
        self.assertEqual(indices[5], 0)


class ExecutionTests(unittest.TestCase):
    def _run(self, bars, signals=None):
        stats = [
            {"atr14": 1.0, "swing_low10": 99.0},
            None,
            None,
        ][:len(bars)]
        if signals is None:
            signals = [True] + [False] * (len(bars) - 1)
        return qb._simulate_one(
            symbol="BTCUSDT",
            strategy="momentum",
            bars=bars,
            stats=stats,
            signals=signals,
            initial_equity=10_000.0,
            risk_pct=1.0,
            fee_bps_per_side=10.0,
            half_spread_bps=2.0,
            slippage_bps_per_side=3.0,
        )

    def test_entry_is_next_open_and_costs_reduce_winning_trade(self):
        bars = [
            make_bar(0, open_price=100.0, close=100.0),
            make_bar(1, open_price=100.0, high=100.5, low=99.5, close=100.2),
            make_bar(2, open_price=100.2, high=104.0, low=99.5, close=103.0),
        ]
        result = self._run(bars)
        self.assertEqual(len(result["trades"]), 1)
        trade = result["trades"][0]
        self.assertEqual(trade["signal_time_utc"], bars[0].close_time_utc)
        self.assertEqual(trade["entry_time_utc"], bars[1].open_time_utc)
        self.assertEqual(trade["next_bar_open_usdt"], 100.0)
        self.assertGreater(trade["entry_fill_usdt"], 100.0)
        self.assertEqual(trade["exit_reason"], "TARGET")
        self.assertGreater(trade["net_pnl_usdt"], 0.0)
        self.assertLess(trade["net_pnl_usdt"], trade["gross_pnl_usdt"])

    def test_if_stop_and_target_touch_in_same_candle_stop_wins(self):
        bars = [
            make_bar(0, open_price=100.0, close=100.0),
            make_bar(1, open_price=100.0, high=100.5, low=99.5, close=100.2),
            make_bar(2, open_price=100.0, high=104.0, low=97.0, close=101.0),
        ]
        result = self._run(bars)
        self.assertEqual(result["trades"][0]["exit_reason"], "STOP_BOTH_HIT")
        self.assertLess(result["trades"][0]["net_pnl_usdt"], 0.0)

    def test_gap_through_stop_fills_at_worse_next_open(self):
        bars = [
            make_bar(0, open_price=100.0, close=100.0),
            make_bar(1, open_price=100.0, high=100.5, low=99.5, close=100.2),
            make_bar(2, open_price=98.0, high=99.0, low=97.5, close=98.5),
        ]
        result = self._run(bars)
        trade = result["trades"][0]
        self.assertEqual(trade["exit_reason"], "STOP_GAP")
        self.assertEqual(trade["exit_trigger_usdt"], 98.0)
        self.assertLess(trade["exit_fill_usdt"], 98.0)
        self.assertLess(trade["net_r"], -1.0)

    def test_signal_is_not_executed_across_missing_hour(self):
        bars = [
            make_bar(0, open_price=100.0, close=100.0),
            make_bar(2, open_price=100.0, close=100.0),
            make_bar(3, open_price=100.0, high=104.0, low=99.5, close=103.0),
        ]
        result = self._run(bars)
        self.assertEqual(result["trades"], [])
        self.assertIsNone(result["open_position"])


class MetricsTests(unittest.TestCase):
    def test_trade_metrics_handles_no_trades(self):
        metrics = qb._trade_metrics([])
        self.assertEqual(metrics["trade_count"], 0)
        self.assertIsNone(metrics["expectancy_net_r"])

    def test_summarise_run_calculates_drawdown_from_closed_trades(self):
        run = {
            "initial_equity_usdt": 1000.0,
            "final_equity_usdt": 990.0,
            "open_position": None,
            "trades": [
                {
                    "net_pnl_usdt": 20.0,
                    "net_r": 2.0,
                    "holding_hours": 3.0,
                    "entry_time_utc": "2026-01-01T00:00:00+00:00",
                    "_equity_after": 1020.0,
                },
                {
                    "net_pnl_usdt": -30.0,
                    "net_r": -1.0,
                    "holding_hours": 2.0,
                    "entry_time_utc": "2026-01-02T00:00:00+00:00",
                    "_equity_after": 990.0,
                },
            ],
        }
        metrics = qb._summarise_run(run)
        self.assertEqual(metrics["trade_count"], 2)
        self.assertAlmostEqual(metrics["max_drawdown_on_closed_trades_pct"], 2.941176, places=5)
        self.assertEqual(metrics["final_equity_usdt"], 990.0)


if __name__ == "__main__":
    unittest.main()
