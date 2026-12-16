#!/usr/bin/env python3
"""Chronological split and cost-stress diagnostics for quant_backtest v0.1.

This is a retrospective robustness report, NOT a clean out-of-sample test:
the complete-sample v0.1 report was inspected before this split was created.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import quant_backtest as qb  # noqa: E402
import quant_engine as qe  # noqa: E402

VALIDATION_VERSION = "0.1.1"
TRAIN_START = "2023-01-01T00:00:00+00:00"
TRAIN_END = "2024-12-31T23:59:59.999+00:00"
LATER_START = "2025-01-01T00:00:00+00:00"
TRADE_FIELDS = ("window", "cost_scenario") + qb.TRADE_FIELDS


def run_validation(
    history_dir: Path,
    manifest_path: Path,
    initial_equity_usdt: float = 10_000.0,
    risk_per_trade_pct: float = 1.0,
    fee_bps_per_side: float = 10.0,
    half_spread_bps: float = 2.0,
    slippage_bps_per_side: float = 3.0,
    allow_stale_snapshot: bool = False,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Run a development slice, later historical slice, and higher-cost stress."""
    scenarios = [
        {
            "name": "development_2023_2024",
            "cost_scenario": "baseline",
            "start_time_utc": TRAIN_START,
            "end_time_utc": TRAIN_END,
            "fee_bps_per_side": fee_bps_per_side,
            "half_spread_bps": half_spread_bps,
            "slippage_bps_per_side": slippage_bps_per_side,
        },
        {
            "name": "later_period_2025_on",
            "cost_scenario": "baseline",
            "start_time_utc": LATER_START,
            "end_time_utc": None,
            "fee_bps_per_side": fee_bps_per_side,
            "half_spread_bps": half_spread_bps,
            "slippage_bps_per_side": slippage_bps_per_side,
        },
        {
            "name": "later_period_2025_on_stress_costs",
            "cost_scenario": "stress",
            "start_time_utc": LATER_START,
            "end_time_utc": None,
            "fee_bps_per_side": fee_bps_per_side,
            "half_spread_bps": max(5.0, half_spread_bps),
            "slippage_bps_per_side": max(10.0, slippage_bps_per_side),
        },
    ]

    windows: dict[str, Any] = {}
    freshness_by_scenario: dict[str, dict[str, Any]] = {}
    ledger: list[dict[str, Any]] = []

    for scenario in scenarios:
        report, trades = qb.run_backtest(
            history_dir=history_dir,
            manifest_path=manifest_path,
            initial_equity_usdt=initial_equity_usdt,
            risk_per_trade_pct=risk_per_trade_pct,
            fee_bps_per_side=scenario["fee_bps_per_side"],
            half_spread_bps=scenario["half_spread_bps"],
            slippage_bps_per_side=scenario["slippage_bps_per_side"],
            start_time_utc=scenario["start_time_utc"],
            end_time_utc=scenario["end_time_utc"],
            allow_stale_snapshot=allow_stale_snapshot,
        )
        freshness = report.get("data_freshness", {})
        freshness_by_scenario[scenario["name"]] = freshness
        windows[scenario["name"]] = {
            "window": {
                "start_time_utc": scenario["start_time_utc"],
                "end_time_utc": scenario["end_time_utc"],
            },
            "cost_scenario": scenario["cost_scenario"],
            "configuration": report["configuration"],
            "period": report["period"],
            "results_by_asset_and_strategy": report["results_by_asset_and_strategy"],
            "trade_weighted_strategy_totals_not_portfolio": report[
                "trade_weighted_strategy_totals_not_portfolio"
            ],
            "data_validation": report["data_validation"],
            "data_freshness": freshness,
        }
        for trade in trades:
            ledger.append({
                "window": scenario["name"],
                "cost_scenario": scenario["cost_scenario"],
                **trade,
            })

    report = {
        "schema_version": 1,
        "validation_version": VALIDATION_VERSION,
        "backtest_version": qb.BACKTEST_VERSION,
        "engine_version_tested": qe.ENGINE_VERSION,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "market": "Binance Spot",
        "universe": list(qe.ASSETS),
        "research_status": "RETROSPECTIVE_DIAGNOSTIC_NOT_CLEAN_OOS",
        "stale_snapshot_override": {
            "requested": allow_stale_snapshot,
            "used": any(
                bool(item.get("stale_snapshot_override_used", False))
                for item in freshness_by_scenario.values()
            ),
            "by_scenario": freshness_by_scenario,
        },
        "clean_out_of_sample": False,
        "why_not_clean_oos": (
            "The complete-sample v0.1 backtest was inspected before this chronological "
            "split was generated. The later-period split is useful for regime and cost "
            "diagnostics but is not an untouched holdout."
        ),
        "methodology": {
            "development_window": "2023-01-01 through 2024-12-31 UTC",
            "later_historical_window": "2025-01-01 UTC through latest available closed 1h candle",
            "thresholds_changed_between_windows": False,
            "capital": "Each asset/strategy test starts from its own independent virtual equity.",
            "no_portfolio_claim": "Do not add independent test returns or strategy totals as if they formed one portfolio.",
            "future_validation_required": (
                "Freeze strategy code and thresholds now; collect future paper-trading "
                "signals prospectively before claiming out-of-sample performance."
            ),
        },
        "scenarios": windows,
        "limitations": [
            "These chronological windows are retrospective diagnostics, not a pristine out-of-sample validation.",
            "The prior full-period report was already examined before these windows were defined.",
            "Independent asset/strategy simulations are not a combined portfolio.",
            "Stress execution costs are assumptions and may still understate real spread, slippage, fees, or market impact.",
            "No parameter search, multiple-testing correction, or statistical significance test is performed.",
            "No API keys, account permissions, or exchange orders are used.",
        ],
    }
    return report, ledger


def _write_ledger(path: Path, ledger: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=TRADE_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(ledger)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Chronological and cost-stress diagnostics for the Spot quant backtest"
    )
    parser.add_argument("--history-dir", type=Path, default=Path("data/history"))
    parser.add_argument("--manifest", type=Path, default=Path("data/manifest.json"))
    parser.add_argument("--summary-output", type=Path, default=Path("reports/backtest_validation.json"))
    parser.add_argument("--trades-output", type=Path, default=Path("reports/backtest_validation_trades.csv"))
    parser.add_argument("--initial-equity-usdt", type=float, default=10_000.0)
    parser.add_argument("--risk-per-trade-pct", type=float, default=1.0)
    parser.add_argument("--fee-bps-per-side", type=float, default=10.0)
    parser.add_argument("--half-spread-bps", type=float, default=2.0)
    parser.add_argument("--slippage-bps-per-side", type=float, default=3.0)
    parser.add_argument(
        "--allow-stale-snapshot",
        action="store_true",
        help=(
            "Allow an old historical snapshot for retrospective diagnostics; "
            "all integrity, quality, alignment, timezone, and future-data checks remain enforced."
        ),
    )
    args = parser.parse_args()

    try:
        report, ledger = run_validation(
            history_dir=args.history_dir,
            manifest_path=args.manifest,
            initial_equity_usdt=args.initial_equity_usdt,
            risk_per_trade_pct=args.risk_per_trade_pct,
            fee_bps_per_side=args.fee_bps_per_side,
            half_spread_bps=args.half_spread_bps,
            slippage_bps_per_side=args.slippage_bps_per_side,
            allow_stale_snapshot=args.allow_stale_snapshot,
        )
    except (qe.DataGateError, OSError, ValueError) as exc:
        print(f"VALIDATION BLOCKED: {exc}", file=sys.stderr)
        return 2

    args.summary_output.parent.mkdir(parents=True, exist_ok=True)
    args.summary_output.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _write_ledger(args.trades_output, ledger)
    closed = sum(1 for row in ledger if row.get("status") == "CLOSED")
    print(
        f"Validation diagnostics complete: {closed} closed trade rows across "
        f"{len(report['scenarios'])} scenarios."
    )
    print(f"Summary: {args.summary_output}")
    print(f"Trades: {args.trades_output}")
    print("WARNING: retrospective diagnostics, not a clean out-of-sample test.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
