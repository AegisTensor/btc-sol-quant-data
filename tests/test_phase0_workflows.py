from __future__ import annotations

import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class PhaseZeroWorkflowTests(unittest.TestCase):
    def _read(self, relative_path: str) -> str:
        path = ROOT / relative_path
        self.assertTrue(path.is_file(), f"Missing workflow: {relative_path}")
        return path.read_text(encoding="utf-8")

    def test_market_data_workflow_has_hourly_schedule(self):
        workflow = self._read(".github/workflows/update-market-data.yml")
        self.assertIn('cron: "17 * * * *"', workflow)
        self.assertIn("workflow_dispatch:", workflow)

    def test_quant_analysis_runs_after_successful_market_data_refresh(self):
        workflow = self._read(".github/workflows/quant-analysis.yml")
        self.assertIn('workflows: ["Update Binance Spot Market Data"]', workflow)
        self.assertIn("types: [completed]", workflow)
        self.assertIn("github.event.workflow_run.conclusion == 'success'", workflow)
        self.assertIn("git fetch origin refs/heads/market-data", workflow)

    def test_health_monitor_checks_staleness_and_notifies_via_issues(self):
        workflow = self._read(".github/workflows/phase0-data-health-alerts.yml")
        self.assertIn('cron: "*/15 * * * *"', workflow)
        self.assertIn("issues: write", workflow)
        self.assertIn("MAX_DATA_AGE_MS = 75 * 60 * 1000", workflow)
        self.assertIn("MAX_REPORT_AGE_MS = 90 * 60 * 1000", workflow)
        self.assertIn("issues.create", workflow)
        self.assertIn("issues.update", workflow)

    def test_market_data_commit_message_covers_all_four_assets(self):
        workflow = self._read(".github/workflows/update-market-data.yml")
        self.assertIn("Update BTC/ETH/SOL/XRP Spot market data", workflow)


if __name__ == "__main__":
    unittest.main()
