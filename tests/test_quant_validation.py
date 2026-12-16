from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

import quant_validation as qv  # noqa: E402


class ValidationStaleSnapshotOverrideTests(unittest.TestCase):
    def _fake_backtest_result(self, allow_stale_snapshot: bool):
        freshness = {
            "status": "STALE_ALLOWED" if allow_stale_snapshot else "CURRENT",
            "stale_snapshot_override_requested": allow_stale_snapshot,
            "stale_snapshot_override_used": allow_stale_snapshot,
            "stale_reasons": ["manifest age exceeded"] if allow_stale_snapshot else [],
        }
        report = {
            "configuration": {
                "allow_stale_snapshot": allow_stale_snapshot,
                "stale_snapshot_override_used": allow_stale_snapshot,
            },
            "period": {},
            "results_by_asset_and_strategy": {},
            "trade_weighted_strategy_totals_not_portfolio": {},
            "data_validation": {},
            "data_freshness": freshness,
        }
        return report, []

    def test_run_validation_blocks_stale_snapshot_by_default(self):
        with patch.object(
            qv.qb, "run_backtest", side_effect=lambda **kwargs: self._fake_backtest_result(
                kwargs["allow_stale_snapshot"]
            )
        ) as run:
            report, _ = qv.run_validation(Path("history"), Path("manifest.json"))

        self.assertEqual(run.call_count, 3)
        self.assertTrue(
            all(not item.kwargs["allow_stale_snapshot"] for item in run.call_args_list)
        )
        self.assertFalse(report["stale_snapshot_override"]["requested"])
        self.assertFalse(report["stale_snapshot_override"]["used"])
        self.assertEqual(
            {item["status"] for item in report["stale_snapshot_override"]["by_scenario"].values()},
            {"CURRENT"},
        )

    def test_run_validation_records_explicit_stale_override(self):
        with patch.object(
            qv.qb, "run_backtest", side_effect=lambda **kwargs: self._fake_backtest_result(
                kwargs["allow_stale_snapshot"]
            )
        ) as run:
            report, _ = qv.run_validation(
                Path("history"),
                Path("manifest.json"),
                allow_stale_snapshot=True,
            )

        self.assertEqual(run.call_count, 3)
        self.assertTrue(
            all(item.kwargs["allow_stale_snapshot"] for item in run.call_args_list)
        )
        self.assertTrue(report["stale_snapshot_override"]["requested"])
        self.assertTrue(report["stale_snapshot_override"]["used"])
        self.assertEqual(
            {item["status"] for item in report["stale_snapshot_override"]["by_scenario"].values()},
            {"STALE_ALLOWED"},
        )
        for scenario in report["scenarios"].values():
            self.assertTrue(scenario["configuration"]["allow_stale_snapshot"])
            self.assertTrue(scenario["configuration"]["stale_snapshot_override_used"])
            self.assertEqual(scenario["data_freshness"]["status"], "STALE_ALLOWED")

    def test_cli_passes_override_only_when_flag_is_present(self):
        with tempfile.TemporaryDirectory() as tmp:
            summary = Path(tmp) / "validation.json"
            trades = Path(tmp) / "trades.csv"
            with (
                patch.object(sys, "argv", [
                    "quant_validation.py",
                    "--summary-output", str(summary),
                    "--trades-output", str(trades),
                    "--allow-stale-snapshot",
                ]),
                patch.object(qv, "run_validation", return_value=({"scenarios": {"one": {}}}, [])) as run,
            ):
                exit_code = qv.main()

            self.assertEqual(exit_code, 0)
            self.assertTrue(summary.is_file())
            self.assertTrue(trades.is_file())
            run.assert_called_once()
            self.assertTrue(run.call_args.kwargs["allow_stale_snapshot"])
            self.assertEqual(json.loads(summary.read_text(encoding="utf-8"))["scenarios"], {"one": {}})


if __name__ == "__main__":
    unittest.main()
