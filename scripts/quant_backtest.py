#!/usr/bin/env python3
"""Read-only, no-look-ahead Binance Spot backtest for quant_engine v0.1 rules.

Each asset/strategy is simulated independently. Signals are evaluated at a
closed 1h candle and filled no earlier than the next contiguous 1h open.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import quant_engine as qe  # noqa: E402

BACKTEST_VERSION = "0.1.1"
STRATEGIES = ("momentum", "breakout", "mean_reversion", "relative_strength")
TRADE_FIELDS = (
    "symbol", "strategy", "status", "signal_time_utc", "entry_time_utc",
    "exit_time_utc", "signal_close_usdt", "next_bar_open_usdt",
    "entry_fill_usdt", "stop_loss_usdt", "take_profit_usdt",
    "exit_trigger_usdt", "exit_fill_usdt", "exit_reason",
    "quantity_base", "entry_fee_usdt", "exit_fee_usdt",
    "gross_pnl_usdt", "net_pnl_usdt", "risk_amount_usdt", "net_r",
    "net_return_on_equity_pct", "holding_bars", "holding_hours",
)


def _indicator_timeline(bars: list[qe.Candle]) -> list[dict[str, Any] | None]:
    """Causal indicator snapshot for every candle; indicators reset at gaps."""
    result: list[dict[str, Any] | None] = [None] * len(bars)
    index_by_open = {bar.open_time_ms: i for i, bar in enumerate(bars)}

    for segment in qe._segments(bars):
        offset = index_by_open[segment[0].open_time_ms]
        closes = [bar.close for bar in segment]
        e7 = qe.ema(closes, 7)
        e25 = qe.ema(closes, 25)
        e50 = qe.ema(closes, 50)
        rsi = qe.rsi_wilder(closes, 14)
        atr = qe.atr_wilder(segment, 14)

        for i, bar in enumerate(segment):
            if i < 49 or i < 24:
                continue
            prior20 = segment[i - 20:i]
            prior10 = segment[i - 10:i]
            volume_reference = math.fsum(x.volume for x in prior20) / 20.0
            volume_ratio = bar.volume / volume_reference if volume_reference > 0 else None
            result[offset + i] = {
                "trend": qe._trend(bar.close, e7[i], e25[i], e50[i]),
                "ema7": e7[i],
                "ema25": e25[i],
                "ema50": e50[i],
                "rsi14": rsi[i],
                "atr14": atr[i],
                "support20": min(x.low for x in prior20),
                "resistance20": max(x.high for x in prior20),
                "swing_low10": min(x.low for x in prior10),
                "volume_ratio20": volume_ratio,
                "return_6_bars": bar.close / segment[i - 6].close - 1.0,
                "return_24h": bar.close / segment[i - 24].close - 1.0,
                "previous_close": segment[i - 1].close,
                "ready": True,
            }
    return result


def _asof_indices(base_bars: list[qe.Candle], higher_bars: list[qe.Candle]) -> list[int]:
    """Index of last higher-timeframe candle closed by each base candle close."""
    result: list[int] = []
    pointer = -1
    for base in base_bars:
        while (
            pointer + 1 < len(higher_bars)
            and higher_bars[pointer + 1].close_time_ms <= base.close_time_ms
        ):
            pointer += 1
        result.append(pointer)
    return result


def _relative_strength_ranks(
    assets: tuple[str, ...],
    timelines: dict[str, list[dict[str, Any] | None]],
    count: int,
) -> list[dict[str, int]]:
    """Cross-sectional 24h ranks using only each synchronized current snapshot."""
    ranks: list[dict[str, int]] = []
    for i in range(count):
        available = [
            symbol for symbol in assets
            if timelines[symbol][i] is not None
            and timelines[symbol][i]["return_24h"] is not None
        ]
        available.sort(
            key=lambda symbol: timelines[symbol][i]["return_24h"],
            reverse=True,
        )
        ranks.append({symbol: rank + 1 for rank, symbol in enumerate(available)})
    return ranks


def _signal_matrix(
    symbol: str,
    one_bars: list[qe.Candle],
    one_stats: list[dict[str, Any] | None],
    four_stats: list[dict[str, Any] | None],
    daily_stats: list[dict[str, Any] | None],
    asof_four: list[int],
    asof_daily: list[int],
    relative_ranks: list[dict[str, int]],
) -> dict[str, list[bool]]:
    """Reproduce the v0.1 setup conditions at each 1h close."""
    signals = {strategy: [False] * len(one_bars) for strategy in STRATEGIES}
    for i, bar in enumerate(one_bars):
        one = one_stats[i]
        four_i = asof_four[i]
        daily_i = asof_daily[i]
        if one is None or four_i < 0 or daily_i < 0:
            continue
        four = four_stats[four_i]
        daily = daily_stats[daily_i]
        if four is None or daily is None:
            continue

        context_not_bearish = (
            four["trend"] != "BEARISH" and daily["trend"] != "BEARISH"
        )
        rsi = one["rsi14"]
        close = bar.close
        signals["momentum"][i] = bool(
            one["trend"] == "BULLISH"
            and context_not_bearish
            and rsi is not None and 52.0 <= rsi <= 70.0
            and close > one["ema7"]
            and one["return_6_bars"] > 0
        )
        signals["breakout"][i] = bool(
            context_not_bearish
            and four["trend"] == "BULLISH"
            and daily["trend"] == "BULLISH"
            and close > one["resistance20"] * 1.001
            and one["volume_ratio20"] is not None
            and one["volume_ratio20"] >= 1.2
            and rsi is not None and 55.0 <= rsi <= 75.0
        )
        signals["mean_reversion"][i] = bool(
            context_not_bearish
            and rsi is not None and rsi <= 32.0
            and close <= one["support20"] * 1.01
            and close > bar.open
            and close > one["previous_close"]
        )
        signals["relative_strength"][i] = bool(
            relative_ranks[i].get(symbol) == 1
            and one["return_24h"] > 0
            and one["trend"] == "BULLISH"
            and four["trend"] == "BULLISH"
            and daily["trend"] == "BULLISH"
            and rsi is not None and 50.0 <= rsi <= 70.0
        )
    return signals


def _simulate_one(
    symbol: str,
    strategy: str,
    bars: list[qe.Candle],
    stats: list[dict[str, Any] | None],
    signals: list[bool],
    initial_equity: float,
    risk_pct: float,
    fee_bps_per_side: float,
    half_spread_bps: float,
    slippage_bps_per_side: float,
    signal_start_ms: int | None = None,
) -> dict[str, Any]:
    """Simulate one asset/strategy stream with next-open fills and cash-only sizing."""
    fee_rate = fee_bps_per_side / 10_000.0
    adverse_rate = (half_spread_bps + slippage_bps_per_side) / 10_000.0
    buy_factor = 1.0 + adverse_rate
    sell_factor = 1.0 - adverse_rate
    equity = initial_equity
    trades: list[dict[str, Any]] = []
    open_position: dict[str, Any] | None = None
    i = 0
    expected_step = qe.TIMEFRAMES["1h"]

    while i < len(bars) - 1:
        if (
            not signals[i]
            or stats[i] is None
            or (signal_start_ms is not None and bars[i].close_time_ms < signal_start_ms)
        ):
            i += 1
            continue

        signal_bar = bars[i]
        entry_bar_index = i + 1
        entry_bar = bars[entry_bar_index]

        # Do not carry a hypothetical market order across a known missing hour
        # such as a documented exchange trading halt.
        if entry_bar.open_time_ms - signal_bar.open_time_ms != expected_step:
            i += 1
            continue

        signal_stats = stats[i]
        entry_fill = entry_bar.open * buy_factor
        structure_distance = max(0.0, entry_fill - signal_stats["swing_low10"])
        risk_distance = max(1.5 * signal_stats["atr14"], structure_distance)
        if risk_distance <= 0 or risk_distance >= entry_fill:
            i += 1
            continue

        risk_budget = equity * risk_pct / 100.0
        cash_cap_quantity = equity / (entry_fill * (1.0 + fee_rate))
        quantity = min(risk_budget / risk_distance, cash_cap_quantity)
        if quantity <= 0:
            i += 1
            continue

        stop = entry_fill - risk_distance
        target = entry_fill + 2.0 * risk_distance
        entry_notional = entry_fill * quantity
        entry_fee = entry_notional * fee_rate
        entry_cost = entry_notional + entry_fee

        exit_index: int | None = None
        exit_trigger: float | None = None
        exit_reason: str | None = None

        for j in range(entry_bar_index, len(bars)):
            candle = bars[j]
            if candle.open <= stop:
                exit_index, exit_trigger, exit_reason = j, candle.open, "STOP_GAP"
                break
            if candle.open >= target:
                exit_index, exit_trigger, exit_reason = j, target, "TARGET_GAP"
                break

            stop_hit = candle.low <= stop
            target_hit = candle.high >= target
            if stop_hit and target_hit:
                # OHLC does not reveal the intrabar sequence: choose the adverse outcome.
                exit_index, exit_trigger, exit_reason = j, stop, "STOP_BOTH_HIT"
                break
            if stop_hit:
                exit_index, exit_trigger, exit_reason = j, stop, "STOP"
                break
            if target_hit:
                exit_index, exit_trigger, exit_reason = j, target, "TARGET"
                break

        if exit_index is None or exit_trigger is None or exit_reason is None:
            last = bars[-1]
            mark_fill = last.close * sell_factor
            mark_fee = quantity * mark_fill * fee_rate
            unrealized = quantity * mark_fill - mark_fee - entry_cost
            open_position = {
                "symbol": symbol,
                "strategy": strategy,
                "entry_time_utc": entry_bar.open_time_utc,
                "entry_fill_usdt": round(entry_fill, 10),
                "stop_loss_usdt": round(stop, 10),
                "take_profit_usdt": round(target, 10),
                "quantity_base": round(quantity, 12),
                "last_close_time_utc": last.close_time_utc,
                "last_close_usdt": last.close,
                "estimated_unrealized_net_pnl_usdt": round(unrealized, 8),
                "note": "Open position marked to market; excluded from closed-trade statistics.",
            }
            break

        exit_bar = bars[exit_index]
        exit_fill = exit_trigger * sell_factor
        exit_notional = exit_fill * quantity
        exit_fee = exit_notional * fee_rate
        gross_pnl = (exit_fill - entry_fill) * quantity
        net_pnl = gross_pnl - entry_fee - exit_fee
        risk_amount = risk_distance * quantity
        net_r = net_pnl / risk_amount if risk_amount > 0 else None
        equity_before = equity
        equity += net_pnl
        hold_bars = exit_index - entry_bar_index + 1

        trades.append({
            "symbol": symbol,
            "strategy": strategy,
            "status": "CLOSED",
            "signal_time_utc": signal_bar.close_time_utc,
            "entry_time_utc": entry_bar.open_time_utc,
            "exit_time_utc": exit_bar.close_time_utc,
            "signal_close_usdt": signal_bar.close,
            "next_bar_open_usdt": entry_bar.open,
            "entry_fill_usdt": entry_fill,
            "stop_loss_usdt": stop,
            "take_profit_usdt": target,
            "exit_trigger_usdt": exit_trigger,
            "exit_fill_usdt": exit_fill,
            "exit_reason": exit_reason,
            "quantity_base": quantity,
            "entry_fee_usdt": entry_fee,
            "exit_fee_usdt": exit_fee,
            "gross_pnl_usdt": gross_pnl,
            "net_pnl_usdt": net_pnl,
            "risk_amount_usdt": risk_amount,
            "net_r": net_r,
            "net_return_on_equity_pct": (net_pnl / equity_before * 100.0) if equity_before else None,
            "holding_bars": hold_bars,
            "holding_hours": float(hold_bars),
            "_equity_after": equity,
        })

        # The exit candle's close can itself produce the next signal. The
        # following iteration can only enter on the subsequent candle's open.
        i = exit_index

    return {
        "trades": trades,
        "open_position": open_position,
        "initial_equity_usdt": initial_equity,
        "final_equity_usdt": equity,
    }


def _trade_metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
    """Trade-level metrics. These do not imply a combined portfolio."""
    if not trades:
        return {
            "trade_count": 0,
            "win_rate_pct": None,
            "profit_factor": None,
            "expectancy_net_r": None,
            "average_winning_net_r": None,
            "average_losing_net_r": None,
            "average_holding_hours": None,
            "max_consecutive_losses": 0,
        }

    winners = [t for t in trades if t["net_pnl_usdt"] > 0]
    losers = [t for t in trades if t["net_pnl_usdt"] < 0]
    gross_profit = math.fsum(t["net_pnl_usdt"] for t in winners)
    gross_loss = abs(math.fsum(t["net_pnl_usdt"] for t in losers))
    profit_factor = gross_profit / gross_loss if gross_loss > 0 else None
    rs = [t["net_r"] for t in trades if t["net_r"] is not None]

    max_losses = 0
    current_losses = 0
    for trade in trades:
        if trade["net_pnl_usdt"] < 0:
            current_losses += 1
            max_losses = max(max_losses, current_losses)
        else:
            current_losses = 0

    return {
        "trade_count": len(trades),
        "win_rate_pct": round(len(winners) / len(trades) * 100.0, 4),
        "profit_factor": round(profit_factor, 6) if profit_factor is not None else None,
        "expectancy_net_r": round(math.fsum(rs) / len(rs), 6) if rs else None,
        "average_winning_net_r": (
            round(math.fsum(t["net_r"] for t in winners) / len(winners), 6)
            if winners else None
        ),
        "average_losing_net_r": (
            round(math.fsum(t["net_r"] for t in losers) / len(losers), 6)
            if losers else None
        ),
        "average_holding_hours": round(
            math.fsum(t["holding_hours"] for t in trades) / len(trades), 4
        ),
        "max_consecutive_losses": max_losses,
    }


def _summarise_run(run: dict[str, Any]) -> dict[str, Any]:
    trades = run["trades"]
    initial = run["initial_equity_usdt"]
    final = run["final_equity_usdt"]
    equity_curve = [initial] + [t["_equity_after"] for t in trades]
    peak = initial
    max_drawdown = 0.0
    for value in equity_curve:
        peak = max(peak, value)
        if peak > 0:
            max_drawdown = max(max_drawdown, (peak - value) / peak)

    yearly: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for trade in trades:
        yearly[trade["entry_time_utc"][:4]].append(trade)

    year_summaries = {}
    for year, year_trades in sorted(yearly.items()):
        metrics = _trade_metrics(year_trades)
        metrics["net_pnl_usdt"] = round(
            math.fsum(t["net_pnl_usdt"] for t in year_trades), 8
        )
        year_summaries[year] = metrics

    metrics = _trade_metrics(trades)
    metrics.update({
        "initial_equity_usdt": round(initial, 8),
        "final_equity_usdt": round(final, 8),
        "net_pnl_usdt": round(final - initial, 8),
        "return_on_initial_equity_pct": round((final / initial - 1.0) * 100.0, 6),
        "max_drawdown_on_closed_trades_pct": round(max_drawdown * 100.0, 6),
        "open_position": run["open_position"],
        "by_entry_year": year_summaries,
    })
    return metrics


def run_backtest(
    history_dir: Path,
    manifest_path: Path,
    initial_equity_usdt: float = 10_000.0,
    risk_per_trade_pct: float = 1.0,
    fee_bps_per_side: float = 10.0,
    half_spread_bps: float = 2.0,
    slippage_bps_per_side: float = 3.0,
    start_time_utc: str | None = None,
    end_time_utc: str | None = None,
    now_utc: datetime | None = None,
    allow_stale_snapshot: bool = False,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Run independent 4-asset x 4-strategy simulations inside a signal window."""
    if initial_equity_usdt <= 0:
        raise ValueError("initial_equity_usdt must be positive")
    if not 0 < risk_per_trade_pct <= 5:
        raise ValueError("risk_per_trade_pct must be > 0 and <= 5")
    if min(fee_bps_per_side, half_spread_bps, slippage_bps_per_side) < 0:
        raise ValueError("cost assumptions must be non-negative")
    if fee_bps_per_side > 500 or half_spread_bps > 500 or slippage_bps_per_side > 500:
        raise ValueError("cost assumptions above 500 bps per side are not supported")

    def parse_utc_ms(value: str | None, field: str) -> int | None:
        if value is None:
            return None
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{field} must be an ISO-8601 timestamp") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError(f"{field} must include an explicit UTC offset")
        return int(parsed.astimezone(timezone.utc).timestamp() * 1000)

    start_ms = parse_utc_ms(start_time_utc, "start_time_utc")
    end_ms = parse_utc_ms(end_time_utc, "end_time_utc")
    if start_ms is not None and end_ms is not None and start_ms > end_ms:
        raise ValueError("start_time_utc must be <= end_time_utc")

    if not manifest_path.is_file():
        raise qe.DataGateError(f"Missing manifest: {manifest_path}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise qe.DataGateError(f"Cannot read manifest: {exc}") from exc
    if (
        manifest.get("market") != "Binance Spot"
        or manifest.get("api_key_used") is not False
        or manifest.get("trading_access_used") is not False
    ):
        raise qe.DataGateError("Manifest is not the expected public, read-only Binance Spot source")

    loaded: dict[str, dict[str, list[qe.Candle]]] = {}
    timelines: dict[str, dict[str, list[dict[str, Any] | None]]] = {}
    source_validation: dict[str, dict[str, Any]] = {}

    for symbol in qe.ASSETS:
        loaded[symbol] = {}
        timelines[symbol] = {}
        source_validation[symbol] = {}
        for interval in qe.TIMEFRAMES:
            path = history_dir / f"{symbol}_{interval}.csv"
            bars = qe.load_candles(path, symbol, interval)
            source_validation[symbol][interval] = qe.validate_manifest_dataset(
                manifest, symbol, interval, path, bars
            )
            loaded[symbol][interval] = bars
            timelines[symbol][interval] = _indicator_timeline(bars)

    # Backtest runs are also gated against the real analysis clock. Historical
    # signal windows remain valid, but the source snapshot itself must be fresh.
    data_freshness = qe.validate_runtime_freshness(
        manifest,
        {symbol: loaded[symbol]["1h"] for symbol in qe.ASSETS},
        now_utc=now_utc,
        allow_stale_snapshot=allow_stale_snapshot,
    )

    # Require full cross-asset timestamp alignment, not just matching latest bars.
    for interval in qe.TIMEFRAMES:
        reference = [bar.open_time_ms for bar in loaded[qe.ASSETS[0]][interval]]
        for symbol in qe.ASSETS[1:]:
            candidate = [bar.open_time_ms for bar in loaded[symbol][interval]]
            if candidate != reference:
                raise qe.DataGateError(f"{interval}: full candle timestamps are not aligned for {symbol}")

    all_base_bars = loaded[qe.ASSETS[0]]["1h"]
    end_index = len(all_base_bars) - 1
    if end_ms is not None:
        eligible_end = [
            i for i, bar in enumerate(all_base_bars)
            if bar.close_time_ms <= end_ms
        ]
        if not eligible_end:
            raise qe.DataGateError("end_time_utc precedes the first available 1h candle")
        end_index = eligible_end[-1]
    base_bars = all_base_bars[:end_index + 1]

    asof_four_full = _asof_indices(all_base_bars, loaded[qe.ASSETS[0]]["4h"])
    asof_daily_full = _asof_indices(all_base_bars, loaded[qe.ASSETS[0]]["1d"])
    relative_ranks_full = _relative_strength_ranks(
        qe.ASSETS,
        {symbol: timelines[symbol]["1h"] for symbol in qe.ASSETS},
        len(all_base_bars),
    )
    asof_four = asof_four_full[:end_index + 1]
    asof_daily = asof_daily_full[:end_index + 1]
    relative_ranks = relative_ranks_full[:end_index + 1]

    results: dict[str, dict[str, Any]] = {}
    all_trades: list[dict[str, Any]] = []
    for symbol in qe.ASSETS:
        signals = _signal_matrix(
            symbol,
            loaded[symbol]["1h"][:end_index + 1],
            timelines[symbol]["1h"][:end_index + 1],
            timelines[symbol]["4h"],
            timelines[symbol]["1d"],
            asof_four,
            asof_daily,
            relative_ranks,
        )
        results[symbol] = {}
        for strategy in STRATEGIES:
            run = _simulate_one(
                symbol=symbol,
                strategy=strategy,
                bars=loaded[symbol]["1h"][:end_index + 1],
                stats=timelines[symbol]["1h"][:end_index + 1],
                signals=signals[strategy],
                initial_equity=initial_equity_usdt,
                risk_pct=risk_per_trade_pct,
                fee_bps_per_side=fee_bps_per_side,
                half_spread_bps=half_spread_bps,
                slippage_bps_per_side=slippage_bps_per_side,
                signal_start_ms=start_ms,
            )
            results[symbol][strategy] = _summarise_run(run)
            for trade in run["trades"]:
                clean = {k: v for k, v in trade.items() if not k.startswith("_")}
                all_trades.append(clean)
            if run["open_position"] is not None:
                op = run["open_position"]
                all_trades.append({
                    "symbol": symbol,
                    "strategy": strategy,
                    "status": "OPEN",
                    "signal_time_utc": "",
                    "entry_time_utc": op["entry_time_utc"],
                    "exit_time_utc": "",
                    "signal_close_usdt": "",
                    "next_bar_open_usdt": "",
                    "entry_fill_usdt": op["entry_fill_usdt"],
                    "stop_loss_usdt": op["stop_loss_usdt"],
                    "take_profit_usdt": op["take_profit_usdt"],
                    "exit_trigger_usdt": "",
                    "exit_fill_usdt": "",
                    "exit_reason": "OPEN_MARK_TO_MARKET",
                    "quantity_base": op["quantity_base"],
                    "entry_fee_usdt": "",
                    "exit_fee_usdt": "",
                    "gross_pnl_usdt": "",
                    "net_pnl_usdt": op["estimated_unrealized_net_pnl_usdt"],
                    "risk_amount_usdt": "",
                    "net_r": "",
                    "net_return_on_equity_pct": "",
                    "holding_bars": "",
                    "holding_hours": "",
                })

    # Cross-asset summary is trade-weighted only; no combined account is simulated.
    strategy_totals: dict[str, Any] = {}
    for strategy in STRATEGIES:
        closed = [
            trade for trade in all_trades
            if trade["strategy"] == strategy and trade["status"] == "CLOSED"
        ]
        strategy_totals[strategy] = _trade_metrics(closed)
        strategy_totals[strategy]["net_pnl_sum_of_independent_runs_usdt"] = round(
            math.fsum(t["net_pnl_usdt"] for t in closed), 8
        )

    end_four_index = asof_four[end_index]
    end_daily_index = asof_daily[end_index]
    if end_four_index < 0 or end_daily_index < 0:
        raise qe.DataGateError("Selected end window has no closed 4h or 1d confirmation candle")
    all_close_times = {
        "1h": base_bars[-1].close_time_utc,
        "4h": loaded[qe.ASSETS[0]]["4h"][end_four_index].close_time_utc,
        "1d": loaded[qe.ASSETS[0]]["1d"][end_daily_index].close_time_utc,
    }
    report = {
        "schema_version": 2,
        "backtest_version": BACKTEST_VERSION,
        "engine_version_tested": qe.ENGINE_VERSION,
        "generated_at_utc": data_freshness["checked_at_utc"],
        "data_freshness": data_freshness,
        "market": "Binance Spot",
        "universe": list(qe.ASSETS),
        "period": {
            "first_1h_open_utc": base_bars[0].open_time_utc,
            "signal_window_start_utc": start_time_utc,
            "signal_window_end_utc": end_time_utc,
            "last_closed_1h_candle_close_utc": all_close_times["1h"],
            "last_closed_4h_candle_close_utc": all_close_times["4h"],
            "last_closed_1d_candle_close_utc": all_close_times["1d"],
        },
        "data_validation": source_validation,
        "configuration": {
            "initial_equity_per_independent_test_usdt": initial_equity_usdt,
            "risk_per_trade_pct_of_current_test_equity": risk_per_trade_pct,
            "fee_bps_per_side": fee_bps_per_side,
            "half_spread_bps_per_side": half_spread_bps,
            "slippage_bps_per_side": slippage_bps_per_side,
            "allow_stale_snapshot": allow_stale_snapshot,
            "stale_snapshot_override_used": data_freshness["stale_snapshot_override_used"],
            "entry_fill": "next contiguous 1h candle open plus half-spread and adverse slippage",
            "exit_fill": "stop/target trigger less half-spread and adverse slippage",
            "stop_distance": "max(1.5 * ATR14 on signal candle, entry fill minus prior 10-bar swing low)",
            "take_profit": "2R",
            "position_sizing": "1% (configurable) of each independent test's current equity; notional capped at available cash including entry fee",
            "same_bar_stop_and_target": "stop first (conservative OHLC ambiguity rule)",
            "gap_through_stop": "fill at next available candle open, then apply costs",
            "signal_timing": "signal at 1h close; entry no earlier than next contiguous 1h open",
        },
        "results_by_asset_and_strategy": results,
        "trade_weighted_strategy_totals_not_portfolio": strategy_totals,
        "limitations": [
            "Each asset/strategy pair is an independent simulation with its own starting equity; results must not be added as if they were one portfolio.",
            "The cross-asset strategy totals are trade-weighted diagnostics only and do not model simultaneous portfolio exposure or correlated risk.",
            "The fee, half-spread, and slippage inputs are explicit assumptions, not a statement of the user's actual Binance fee tier or observed execution quality.",
            "Liquidity, market impact beyond the slippage assumption, exchange minimum notional/quantity filters, latency, partial fills, and rejected orders are not modelled.",
            "Signals are fixed v0.1 heuristics; the report does not optimize parameters or prove future profitability.",
            "OHLC data cannot reveal intrabar ordering; simultaneous stop/target touches are conservatively counted as stop exits.",
            "Open positions at the end of the dataset are marked to market and excluded from closed-trade metrics.",
            "This is a historical research simulation, not an order instruction; no API keys, account permissions, or trading endpoints are used.",
        ],
    }
    return report, all_trades


def _write_trades_csv(path: Path, trades: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=TRADE_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(trades)


def main() -> int:
    parser = argparse.ArgumentParser(description="No-look-ahead Binance Spot backtest for quant_engine v0.1")
    parser.add_argument("--history-dir", type=Path, default=Path("data/history"))
    parser.add_argument("--manifest", type=Path, default=Path("data/manifest.json"))
    parser.add_argument("--summary-output", type=Path, default=Path("reports/backtest_summary.json"))
    parser.add_argument("--trades-output", type=Path, default=Path("reports/backtest_trades.csv"))
    parser.add_argument("--initial-equity-usdt", type=float, default=10_000.0)
    parser.add_argument("--risk-per-trade-pct", type=float, default=1.0)
    parser.add_argument("--fee-bps-per-side", type=float, default=10.0)
    parser.add_argument("--half-spread-bps", type=float, default=2.0)
    parser.add_argument("--slippage-bps-per-side", type=float, default=3.0)
    parser.add_argument("--start-time-utc", type=str, default=None)
    parser.add_argument("--end-time-utc", type=str, default=None)
    parser.add_argument(
        "--allow-stale-snapshot",
        action="store_true",
        help=(
            "Allow a stale but otherwise integrity-valid snapshot for historical research. "
            "Default behavior blocks stale data; the override is recorded in the JSON report."
        ),
    )
    args = parser.parse_args()

    try:
        report, trades = run_backtest(
            history_dir=args.history_dir,
            manifest_path=args.manifest,
            initial_equity_usdt=args.initial_equity_usdt,
            risk_per_trade_pct=args.risk_per_trade_pct,
            fee_bps_per_side=args.fee_bps_per_side,
            half_spread_bps=args.half_spread_bps,
            slippage_bps_per_side=args.slippage_bps_per_side,
            start_time_utc=args.start_time_utc,
            end_time_utc=args.end_time_utc,
            allow_stale_snapshot=args.allow_stale_snapshot,
        )
    except (qe.DataGateError, OSError, ValueError) as exc:
        print(f"BACKTEST BLOCKED: {exc}", file=sys.stderr)
        return 2

    args.summary_output.parent.mkdir(parents=True, exist_ok=True)
    args.summary_output.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _write_trades_csv(args.trades_output, trades)
    closed_count = sum(1 for t in trades if t.get("status") == "CLOSED")
    print(
        f"Backtest complete: {closed_count} closed trades across "
        f"{len(qe.ASSETS)} assets and {len(STRATEGIES)} strategies."
    )
    print(f"Summary: {args.summary_output}")
    print(f"Trades: {args.trades_output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
