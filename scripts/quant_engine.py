#!/usr/bin/env python3
"""Deterministic, read-only multi-timeframe research engine for Binance Spot OHLCV.

This module produces auditable setup candidates. It does not place orders.
It uses only the Python standard library and refuses stale, degraded, or
hash-mismatched datasets.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import statistics
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT")
TIMEFRAMES = {"1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
REQUIRED_FIELDS = (
    "symbol", "interval", "open_time_ms", "open_time_utc",
    "open", "high", "low", "close", "volume",
    "close_time_ms", "close_time_utc", "quote_asset_volume",
    "number_of_trades", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
)
ACCEPTED_QUALITY = {"HEALTHY", "KNOWN_MARKET_HALT"}
ENGINE_VERSION = "0.1.1"
MAX_1H_DATA_AGE_MINUTES = 75.0
MAX_CLOCK_SKEW_SECONDS = 120.0


class DataGateError(ValueError):
    """Raised when one or more source datasets are not safe to analyse."""


@dataclass(frozen=True)
class Candle:
    symbol: str
    interval: str
    open_time_ms: int
    open_time_utc: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    close_time_ms: int
    close_time_utc: str
    number_of_trades: int


def _finite_float(value: str, field: str, line: int) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise DataGateError(f"CSV line {line}: invalid {field}") from exc
    if not math.isfinite(parsed):
        raise DataGateError(f"CSV line {line}: non-finite {field}")
    return parsed


def load_candles(path: Path, symbol: str, interval: str) -> list[Candle]:
    """Load and strictly validate one Binance kline CSV."""
    if interval not in TIMEFRAMES:
        raise DataGateError(f"Unsupported interval: {interval}")
    if not path.is_file():
        raise DataGateError(f"Missing dataset: {path}")

    bars: list[Candle] = []
    step = TIMEFRAMES[interval]
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != REQUIRED_FIELDS:
            raise DataGateError(f"{path}: CSV schema does not match the pipeline schema")
        for line, row in enumerate(reader, start=2):
            if row["symbol"] != symbol or row["interval"] != interval:
                raise DataGateError(
                    f"{path}:{line}: expected {symbol} {interval}, "
                    f"found {row['symbol']} {row['interval']}"
                )
            try:
                open_ms = int(row["open_time_ms"])
                close_ms = int(row["close_time_ms"])
                trades = int(row["number_of_trades"])
            except (TypeError, ValueError) as exc:
                raise DataGateError(f"{path}:{line}: invalid integer field") from exc

            o = _finite_float(row["open"], "open", line)
            h = _finite_float(row["high"], "high", line)
            low = _finite_float(row["low"], "low", line)
            c = _finite_float(row["close"], "close", line)
            volume = _finite_float(row["volume"], "volume", line)
            quote_volume = _finite_float(row["quote_asset_volume"], "quote_asset_volume", line)
            taker_base = _finite_float(row["taker_buy_base_asset_volume"], "taker_buy_base_asset_volume", line)
            taker_quote = _finite_float(row["taker_buy_quote_asset_volume"], "taker_buy_quote_asset_volume", line)

            if min(o, h, low, c) <= 0 or not (low <= min(o, c) <= max(o, c) <= h):
                raise DataGateError(f"{path}:{line}: invalid OHLC relationship")
            if min(volume, quote_volume, taker_base, taker_quote, trades) < 0:
                raise DataGateError(f"{path}:{line}: negative volume or trade count")
            if taker_base > volume + 1e-9 or taker_quote > quote_volume + 1e-7:
                raise DataGateError(f"{path}:{line}: taker-buy volume exceeds total volume")
            expected_open_utc = datetime.fromtimestamp(open_ms / 1000, timezone.utc).isoformat()
            expected_close_utc = datetime.fromtimestamp(close_ms / 1000, timezone.utc).isoformat()
            if row["open_time_utc"] != expected_open_utc:
                raise DataGateError(f"{path}:{line}: open_time_utc does not match open_time_ms")
            if row["close_time_utc"] != expected_close_utc:
                raise DataGateError(f"{path}:{line}: close_time_utc does not match close_time_ms")
            if open_ms % step:
                raise DataGateError(f"{path}:{line}: misaligned open timestamp")
            if close_ms < open_ms or close_ms > open_ms + step - 1:
                raise DataGateError(f"{path}:{line}: close timestamp outside candle interval")
            if bars and open_ms <= bars[-1].open_time_ms:
                raise DataGateError(f"{path}:{line}: timestamps are duplicated or out of order")

            bars.append(Candle(
                symbol=symbol,
                interval=interval,
                open_time_ms=open_ms,
                open_time_utc=row["open_time_utc"],
                open=o,
                high=h,
                low=low,
                close=c,
                volume=volume,
                close_time_ms=close_ms,
                close_time_utc=row["close_time_utc"],
                number_of_trades=trades,
            ))

    if not bars:
        raise DataGateError(f"{path}: dataset is empty")
    return bars


def validate_manifest_dataset(
    manifest: dict[str, Any], symbol: str, interval: str, path: Path, bars: list[Candle]
) -> dict[str, Any]:
    """Verify source manifest, dataset hash, row count, quality, and freshness."""
    key = f"{symbol}_{interval}"
    item = manifest.get("datasets", {}).get(key)
    if not isinstance(item, dict):
        raise DataGateError(f"Manifest is missing {key}")
    quality = item.get("quality", {})
    quality_status = quality.get("quality_status")
    freshness = quality.get("freshness_status")
    if quality_status not in ACCEPTED_QUALITY:
        raise DataGateError(f"{key}: blocked quality status {quality_status!r}")
    if freshness != "CURRENT":
        raise DataGateError(f"{key}: data freshness is {freshness!r}, not CURRENT")

    expected_hash = item.get("sha256")
    actual_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    if not expected_hash or actual_hash != expected_hash:
        raise DataGateError(f"{key}: SHA-256 does not match data/manifest.json")
    if quality.get("rows") != len(bars):
        raise DataGateError(f"{key}: manifest row count does not match CSV")
    if quality.get("last_open_utc") != bars[-1].open_time_utc:
        raise DataGateError(f"{key}: manifest last candle does not match CSV")
    return {
        "quality_status": quality_status,
        "freshness_status": freshness,
        "rows": len(bars),
        "first_open_utc": bars[0].open_time_utc,
        "last_open_utc": bars[-1].open_time_utc,
        "last_close_utc": bars[-1].close_time_utc,
        "sha256": actual_hash,
        "known_market_halt_ids": quality.get("known_market_halt_ids", []),
    }



def _parse_utc_timestamp(value: Any, field: str) -> datetime:
    """Parse an ISO-8601 timestamp that must include an explicit UTC offset."""
    if not isinstance(value, str) or not value.strip():
        raise DataGateError(f"Manifest field {field} must be a non-empty ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise DataGateError(f"Manifest field {field} is not a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DataGateError(f"Manifest field {field} must include an explicit UTC offset")
    return parsed.astimezone(timezone.utc)


def validate_runtime_freshness(
    manifest: dict[str, Any],
    one_hour_bars_by_symbol: dict[str, list[Candle]],
    *,
    now_utc: datetime | None = None,
    max_age_minutes: float = MAX_1H_DATA_AGE_MINUTES,
    allow_stale_snapshot: bool = False,
) -> dict[str, Any]:
    """Validate runtime freshness; optionally record, but do not reject, a stale backtest snapshot."""
    if not math.isfinite(max_age_minutes) or max_age_minutes <= 0:
        raise ValueError("max_age_minutes must be a positive finite number")

    checked_at = now_utc or datetime.now(timezone.utc)
    if not isinstance(checked_at, datetime):
        raise DataGateError("Analysis clock must be a timezone-aware datetime")
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        raise DataGateError("Analysis clock must include an explicit UTC offset")
    checked_at = checked_at.astimezone(timezone.utc)

    generated_at = _parse_utc_timestamp(manifest.get("generated_at_utc"), "generated_at_utc")
    binance_time = _parse_utc_timestamp(
        manifest.get("binance_server_time_utc"), "binance_server_time_utc"
    )
    clock_tolerance = timedelta(seconds=MAX_CLOCK_SKEW_SECONDS)
    if generated_at > checked_at + clock_tolerance:
        raise DataGateError("Manifest generated_at_utc is in the future relative to the analysis clock")
    if binance_time > checked_at + clock_tolerance:
        raise DataGateError("Manifest binance_server_time_utc is in the future relative to the analysis clock")

    manifest_age_minutes = (checked_at - generated_at).total_seconds() / 60.0
    stale_reasons: list[str] = []
    if manifest_age_minutes > max_age_minutes:
        stale_reasons.append(
            f"manifest_age_minutes={manifest_age_minutes:.2f} exceeds {max_age_minutes:.2f}"
        )

    candle_ages: dict[str, float] = {}
    candle_closes: dict[str, datetime] = {}
    for symbol in ASSETS:
        bars = one_hour_bars_by_symbol.get(symbol)
        if not bars:
            raise DataGateError(f"Missing latest closed 1h candle for {symbol}")
        last_close = _parse_utc_timestamp(bars[-1].close_time_utc, f"{symbol} 1h close_time_utc")
        age_seconds = (checked_at - last_close).total_seconds()
        if age_seconds < -MAX_CLOCK_SKEW_SECONDS:
            raise DataGateError(f"{symbol} 1h latest candle close is in the future")
        age_minutes = max(0.0, age_seconds / 60.0)
        if age_minutes > max_age_minutes:
            stale_reasons.append(
                f"{symbol}_1h_age_minutes={age_minutes:.2f} exceeds {max_age_minutes:.2f}"
            )
        candle_ages[symbol] = age_minutes
        candle_closes[symbol] = last_close

    if len(set(candle_closes.values())) != 1:
        raise DataGateError("1h latest closed candles are not aligned across the four assets")

    if stale_reasons and not allow_stale_snapshot:
        raise DataGateError(
            "Snapshot is stale at analysis time: " + "; ".join(stale_reasons)
        )

    last_close = next(iter(candle_closes.values()))
    return {
        "status": "STALE_ALLOWED" if stale_reasons else "CURRENT",
        "stale_snapshot_override_requested": allow_stale_snapshot,
        "stale_snapshot_override_used": bool(stale_reasons and allow_stale_snapshot),
        "stale_reasons": stale_reasons,
        "checked_at_utc": checked_at.isoformat(),
        "manifest_generated_at_utc": generated_at.isoformat(),
        "binance_server_time_utc": binance_time.isoformat(),
        "manifest_age_minutes": round(manifest_age_minutes, 3),
        "last_closed_1h_candle_close_utc": last_close.isoformat(),
        "data_age_minutes": round(max(candle_ages.values()), 3),
        "data_age_minutes_by_asset": {
            symbol: round(age, 3) for symbol, age in candle_ages.items()
        },
        "max_allowed_data_age_minutes": max_age_minutes,
        "clock_skew_tolerance_seconds": MAX_CLOCK_SKEW_SECONDS,
    }


def ema(values: list[float], period: int) -> list[float | None]:
    """EMA seeded with the first-period simple average."""
    if period <= 0:
        raise ValueError("period must be positive")
    result: list[float | None] = [None] * len(values)
    if len(values) < period:
        return result
    seed = math.fsum(values[:period]) / period
    result[period - 1] = seed
    alpha = 2.0 / (period + 1.0)
    previous = seed
    for index in range(period, len(values)):
        previous = alpha * values[index] + (1.0 - alpha) * previous
        result[index] = previous
    return result


def rsi_wilder(values: list[float], period: int = 14) -> list[float | None]:
    """Wilder RSI with an initial arithmetic mean of gains and losses."""
    if period <= 0:
        raise ValueError("period must be positive")
    result: list[float | None] = [None] * len(values)
    if len(values) <= period:
        return result

    gains: list[float] = []
    losses: list[float] = []
    for index in range(1, period + 1):
        delta = values[index] - values[index - 1]
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))

    average_gain = math.fsum(gains) / period
    average_loss = math.fsum(losses) / period

    def value(gain: float, loss: float) -> float:
        if loss == 0:
            return 100.0 if gain > 0 else 50.0
        if gain == 0:
            return 0.0
        relative_strength = gain / loss
        return 100.0 - 100.0 / (1.0 + relative_strength)

    result[period] = value(average_gain, average_loss)
    for index in range(period + 1, len(values)):
        delta = values[index] - values[index - 1]
        gain = max(delta, 0.0)
        loss = max(-delta, 0.0)
        average_gain = ((period - 1) * average_gain + gain) / period
        average_loss = ((period - 1) * average_loss + loss) / period
        result[index] = value(average_gain, average_loss)
    return result


def atr_wilder(bars: list[Candle], period: int = 14) -> list[float | None]:
    """Wilder ATR; the first true range uses high-low."""
    if period <= 0:
        raise ValueError("period must be positive")
    result: list[float | None] = [None] * len(bars)
    if len(bars) < period:
        return result

    true_ranges: list[float] = []
    for index, bar in enumerate(bars):
        if index == 0:
            true_range = bar.high - bar.low
        else:
            previous_close = bars[index - 1].close
            true_range = max(
                bar.high - bar.low,
                abs(bar.high - previous_close),
                abs(bar.low - previous_close),
            )
        true_ranges.append(true_range)

    previous_atr = math.fsum(true_ranges[:period]) / period
    result[period - 1] = previous_atr
    for index in range(period, len(bars)):
        previous_atr = ((period - 1) * previous_atr + true_ranges[index]) / period
        result[index] = previous_atr
    return result


def _segments(bars: list[Candle]) -> list[list[Candle]]:
    """Split on missing expected opens; never create synthetic candles."""
    if not bars:
        return []
    step = TIMEFRAMES[bars[0].interval]
    groups: list[list[Candle]] = []
    current = [bars[0]]
    for bar in bars[1:]:
        if bar.open_time_ms - current[-1].open_time_ms != step:
            groups.append(current)
            current = [bar]
        else:
            current.append(bar)
    groups.append(current)
    return groups


def _trend(close: float, ema7: float | None, ema25: float | None, ema50: float | None) -> str:
    if ema7 is None or ema25 is None or ema50 is None:
        return "INSUFFICIENT_HISTORY"
    if close > ema25 and ema7 > ema25 > ema50:
        return "BULLISH"
    if close < ema25 and ema7 < ema25 < ema50:
        return "BEARISH"
    return "NEUTRAL"


def _latest_timeframe(bars: list[Candle], interval: str) -> dict[str, Any]:
    """Calculate indicators on contiguous segments, then describe the last bar."""
    segments = _segments(bars)
    latest_segment = segments[-1]
    minimum_warmup = 50
    if len(latest_segment) < minimum_warmup:
        raise DataGateError(
            f"{bars[0].symbol} {interval}: only {len(latest_segment)} contiguous bars; "
            f"{minimum_warmup} required"
        )

    closes = [bar.close for bar in latest_segment]
    e7 = ema(closes, 7)
    e25 = ema(closes, 25)
    e50 = ema(closes, 50)
    rsi14 = rsi_wilder(closes, 14)
    atr14 = atr_wilder(latest_segment, 14)
    index = len(latest_segment) - 1
    bar = latest_segment[index]

    if index < 20:
        raise DataGateError(f"{bars[0].symbol} {interval}: insufficient 20-bar context")
    prior_20 = latest_segment[index - 20:index]
    prior_10 = latest_segment[index - 10:index]
    volume_reference = statistics.fmean(item.volume for item in prior_20)
    volume_ratio = (bar.volume / volume_reference) if volume_reference > 0 else None

    return_6 = None
    return_24 = None
    if interval == "1h" and index >= 24:
        return_6 = bar.close / latest_segment[index - 6].close - 1.0
        return_24 = bar.close / latest_segment[index - 24].close - 1.0
    elif interval == "4h" and index >= 6:
        return_24 = bar.close / latest_segment[index - 6].close - 1.0
    elif interval == "1d" and index >= 1:
        return_24 = bar.close / latest_segment[index - 1].close - 1.0

    result = {
        "interval": interval,
        "as_of_utc": bar.close_time_utc,
        "open_time_utc": bar.open_time_utc,
        "close": bar.close,
        "ema7": e7[index],
        "ema25": e25[index],
        "ema50": e50[index],
        "rsi14": rsi14[index],
        "atr14": atr14[index],
        "trend": _trend(bar.close, e7[index], e25[index], e50[index]),
        "support20": min(item.low for item in prior_20),
        "resistance20": max(item.high for item in prior_20),
        "swing_low10": min(item.low for item in prior_10),
        "volume_ratio20": volume_ratio,
        "return_6_bars": return_6,
        "return_24h": return_24,
        "contiguous_bars": len(latest_segment),
        "known_gap_segments": len(segments) - 1,
    }
    return result


def _round(value: float | None, digits: int = 8) -> float | None:
    if value is None:
        return None
    if not math.isfinite(value):
        return None
    return round(value, digits)


def _risk_plan(
    entry: float, atr: float, swing_low: float,
    account_equity: float | None, risk_pct: float
) -> dict[str, Any]:
    """Create an illustrative 1R stop / 2R target and optional spot sizing."""
    structure_distance = max(0.0, entry - swing_low)
    risk_distance = max(1.5 * atr, structure_distance)
    if risk_distance <= 0 or risk_distance >= entry:
        raise DataGateError("Unable to form a positive stop below the reference price")
    stop = entry - risk_distance
    target = entry + 2.0 * risk_distance
    sizing = None
    if account_equity is not None:
        risk_budget = account_equity * risk_pct / 100.0
        raw_quantity = risk_budget / risk_distance
        quantity_cap = account_equity / entry
        quantity = min(raw_quantity, quantity_cap)
        notional = quantity * entry
        actual_risk = quantity * risk_distance
        sizing = {
            "account_equity_usdt": _round(account_equity, 4),
            "risk_budget_usdt": _round(risk_budget, 8),
            "quantity_base": _round(quantity, 10),
            "notional_usdt": _round(notional, 8),
            "actual_price_risk_usdt": _round(actual_risk, 8),
            "actual_equity_risk_pct": _round(actual_risk / account_equity * 100.0, 6),
            "notional_capped_at_100pct_equity": quantity < raw_quantity,
        }
    return {
        "reference_entry_usdt": _round(entry),
        "stop_loss_usdt": _round(stop),
        "take_profit_2r_usdt": _round(target),
        "risk_distance_usdt": _round(risk_distance),
        "reward_to_risk": 2.0,
        "sizing": sizing,
        "costs_included": False,
    }


def analyse(
    history_dir: Path,
    manifest_path: Path,
    account_equity_usdt: float | None = None,
    risk_per_trade_pct: float = 1.0,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Analyse all 4x3 datasets; fail closed if any input fails the data gate."""
    if account_equity_usdt is not None and account_equity_usdt <= 0:
        raise ValueError("account_equity_usdt must be greater than zero")
    if not 0 < risk_per_trade_pct <= 5:
        raise ValueError("risk_per_trade_pct must be > 0 and <= 5")

    if not manifest_path.is_file():
        raise DataGateError(f"Missing manifest: {manifest_path}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DataGateError(f"Cannot read manifest: {exc}") from exc
    if manifest.get("market") != "Binance Spot" or manifest.get("api_key_used") is not False:
        raise DataGateError("Manifest is not the expected public, read-only Binance Spot source")
    if manifest.get("trading_access_used") is not False:
        raise DataGateError("Manifest indicates trading access was used")

    loaded: dict[str, dict[str, list[Candle]]] = {}
    source_checks: dict[str, dict[str, Any]] = {}
    timeframe_stats: dict[str, dict[str, dict[str, Any]]] = {}

    for symbol in ASSETS:
        loaded[symbol] = {}
        source_checks[symbol] = {}
        timeframe_stats[symbol] = {}
        for interval in TIMEFRAMES:
            path = history_dir / f"{symbol}_{interval}.csv"
            bars = load_candles(path, symbol, interval)
            source_checks[symbol][interval] = validate_manifest_dataset(
                manifest, symbol, interval, path, bars
            )
            loaded[symbol][interval] = bars
            timeframe_stats[symbol][interval] = _latest_timeframe(bars, interval)

    # Relative-strength comparisons are meaningful only when each asset is
    # evaluated at the same last-closed candle for a given timeframe.
    for interval in TIMEFRAMES:
        close_times = {
            symbol: loaded[symbol][interval][-1].close_time_ms
            for symbol in ASSETS
        }
        if len(set(close_times.values())) != 1:
            raise DataGateError(
                f"{interval}: assets are not aligned to the same last-closed candle: "
                + ", ".join(f"{symbol}={value}" for symbol, value in close_times.items())
            )

    data_freshness = validate_runtime_freshness(
        manifest,
        {symbol: loaded[symbol]["1h"] for symbol in ASSETS},
        now_utc=now_utc,
    )

    returns = {
        symbol: timeframe_stats[symbol]["1h"]["return_24h"]
        for symbol in ASSETS
    }
    ranked = sorted(
        (symbol for symbol in ASSETS if returns[symbol] is not None),
        key=lambda symbol: returns[symbol],
        reverse=True,
    )
    relative_rank = {symbol: index + 1 for index, symbol in enumerate(ranked)}

    asset_results: dict[str, Any] = {}
    for symbol in ASSETS:
        one = timeframe_stats[symbol]["1h"]
        four = timeframe_stats[symbol]["4h"]
        daily = timeframe_stats[symbol]["1d"]
        context_not_bearish = four["trend"] != "BEARISH" and daily["trend"] != "BEARISH"

        rsi = one["rsi14"]
        return_6 = one["return_6_bars"]
        return_24 = one["return_24h"]
        volume_ratio = one["volume_ratio20"]
        close = one["close"]
        checks = {
            "momentum": bool(
                one["trend"] == "BULLISH"
                and context_not_bearish
                and rsi is not None and 52.0 <= rsi <= 70.0
                and close > one["ema7"]
                and return_6 is not None and return_6 > 0
            ),
            "breakout": bool(
                context_not_bearish
                and four["trend"] == "BULLISH"
                and daily["trend"] == "BULLISH"
                and close > one["resistance20"] * 1.001
                and volume_ratio is not None and volume_ratio >= 1.2
                and rsi is not None and 55.0 <= rsi <= 75.0
            ),
            "mean_reversion": bool(
                context_not_bearish
                and rsi is not None and rsi <= 32.0
                and close <= one["support20"] * 1.01
                and close > loaded[symbol]["1h"][-1].open
                and close > loaded[symbol]["1h"][-2].close
            ),
            "relative_strength": bool(
                relative_rank.get(symbol) == 1
                and return_24 is not None and return_24 > 0
                and one["trend"] == "BULLISH"
                and four["trend"] == "BULLISH"
                and daily["trend"] == "BULLISH"
                and rsi is not None and 50.0 <= rsi <= 70.0
            ),
        }
        strategies = [name for name, enabled in checks.items() if enabled]
        status = "LONG_CANDIDATE" if strategies else "NO_LONG_SETUP"

        trade_plan = None
        if strategies:
            if one["atr14"] is None:
                raise DataGateError(f"{symbol}: ATR is unavailable for a setup candidate")
            trade_plan = _risk_plan(
                entry=close,
                atr=one["atr14"],
                swing_low=one["swing_low10"],
                account_equity=account_equity_usdt,
                risk_pct=risk_per_trade_pct,
            )

        asset_results[symbol] = {
            "status": status,
            "reference_price_usdt": _round(close),
            "as_of_utc": one["as_of_utc"],
            "relative_strength_rank_24h": relative_rank.get(symbol),
            "relative_return_24h_pct": _round(return_24 * 100.0 if return_24 is not None else None, 4),
            "timeframes": timeframe_stats[symbol],
            "strategy_checks": checks,
            "strategies_triggered": strategies,
            "trade_plan": trade_plan,
            "interpretation": (
                "Research candidate only; requires manual review."
                if strategies else "No defined long setup at the latest closed 1h candle."
            ),
        }

    return {
        "schema_version": 2,
        "engine_version": ENGINE_VERSION,
        "generated_at_utc": data_freshness["checked_at_utc"],
        "data_freshness": data_freshness,
        "market": "Binance Spot",
        "universe": list(ASSETS),
        "primary_timeframe": "1h",
        "confirmation_timeframes": ["4h", "1d"],
        "methodology": {
            "indicators": ["EMA 7/25/50", "RSI 14 (Wilder)", "ATR 14 (Wilder)", "20-bar support/resistance", "20-bar relative volume"],
            "strategies": ["momentum", "breakout", "mean_reversion", "relative_strength"],
            "risk_reward_reference": 2.0,
            "risk_per_trade_pct": risk_per_trade_pct,
            "account_equity_provided": account_equity_usdt is not None,
            "data_quality_gate": "HEALTHY or KNOWN_MARKET_HALT and manifest/CSV hashes must match",
            "runtime_freshness_gate": f"analysis-time UTC clock; manifest and latest 1h candle age <= {MAX_1H_DATA_AGE_MINUTES:.0f} minutes",
            "gap_policy": "Indicators restart after a missing expected candle; no synthetic or forward-filled prices",
            "fees_slippage_included": False,
            "portfolio_aggregation": False,
        },
        "source_validation": source_checks,
        "assets": asset_results,
        "limitations": [
            "Heuristic setup filters are preliminary and have not been validated by out-of-sample backtesting.",
            "A LONG_CANDIDATE is not an order instruction or a probability of profit.",
            "Fees, spread, slippage, liquidity, funding, and portfolio-wide exposure are not modelled.",
            "Position sizing is illustrative per asset and does not allocate a shared portfolio across simultaneous candidates.",
            "No API keys, account permissions, or order execution are used.",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only BTC/ETH/SOL/XRP multi-timeframe quant research engine")
    parser.add_argument("--history-dir", type=Path, default=ROOT / "data" / "history")
    parser.add_argument("--manifest", type=Path, default=ROOT / "data" / "manifest.json")
    parser.add_argument("--output", type=Path, default=ROOT / "reports" / "quant_analysis.json")
    parser.add_argument("--account-equity-usdt", type=float, default=None)
    parser.add_argument("--risk-per-trade-pct", type=float, default=1.0)
    args = parser.parse_args()

    try:
        result = analyse(
            history_dir=args.history_dir,
            manifest_path=args.manifest,
            account_equity_usdt=args.account_equity_usdt,
            risk_per_trade_pct=args.risk_per_trade_pct,
        )
    except (DataGateError, OSError, ValueError) as exc:
        print(f"[DATA GATE BLOCKED] {exc}", file=sys.stderr)
        return 2

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    print(f"Analysis written to {args.output}")
    for symbol, item in result["assets"].items():
        strategies = ",".join(item["strategies_triggered"]) or "-"
        print(
            f"{symbol}: {item['status']} | rank24h={item['relative_strength_rank_24h']} "
            f"| strategies={strategies}"
        )
    print("No orders were placed. Fees and slippage are not included.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
