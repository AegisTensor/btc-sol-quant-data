from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"


class PhaseZeroWorkflowTests(unittest.TestCase):
    def _read(self, relative_path: str) -> str:
        path = ROOT / relative_path
        self.assertTrue(path.is_file(), f"Missing workflow: {relative_path}")
        return path.read_text(encoding="utf-8")

    def test_workflows_parse_as_yaml_and_have_executable_jobs(self):
        ruby = shutil.which("ruby")
        if ruby is None:
            self.skipTest("Ruby/Psych is required for workflow YAML structural validation")
        validator = r"""
require "yaml"
ARGV.each do |path|
  document = YAML.load_file(path, aliases: true)
  abort "#{path}: workflow root must be a mapping" unless document.is_a?(Hash)
  jobs = document["jobs"]
  abort "#{path}: jobs must be a non-empty mapping" unless jobs.is_a?(Hash) && !jobs.empty?
  jobs.each do |name, job|
    abort "#{path}: job #{name} must be a mapping" unless job.is_a?(Hash)
    abort "#{path}: job #{name} missing runs-on" unless job["runs-on"]
    steps = job["steps"]
    abort "#{path}: job #{name} steps must be a non-empty array" unless steps.is_a?(Array) && !steps.empty?
    steps.each_with_index do |step, index|
      abort "#{path}: job #{name} step #{index} must define run or uses" unless step.is_a?(Hash) && (step["run"] || step["uses"])
    end
  end
end
"""
        paths = sorted(str(path) for path in WORKFLOWS.glob("*.yml"))
        self.assertTrue(paths, "No workflow YAML files found")
        result = subprocess.run(
            [ruby, "-e", validator, *paths],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)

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

    def test_health_monitor_uses_wider_operational_tolerance(self):
        workflow = self._read(".github/workflows/phase0-data-health-alerts.yml")
        engine = self._read("scripts/quant_engine.py")
        self.assertIn('cron: "*/15 * * * *"', workflow)
        self.assertIn("issues: write", workflow)
        self.assertIn("MAX_DATA_AGE_MS = 120 * 60 * 1000", workflow)
        self.assertIn("MAX_REPORT_AGE_MS = 90 * 60 * 1000", workflow)
        self.assertIn("REPORT_BUILD_GRACE_MS = 30 * 60 * 1000", workflow)
        self.assertIn("MAX_SCHEDULE_AGE_MS = 120 * 60 * 1000", workflow)
        self.assertIn("workflow_dispatch:", workflow)
        self.assertIn("actions: read", workflow)
        self.assertIn('event: "schedule"', workflow)
        self.assertIn('item.name === "Update Binance Spot Market Data"', workflow)
        self.assertIn("hasOpenIssue(updateFailureTitle)", workflow)
        self.assertIn("hasOpenIssue(missedScheduleTitle)", workflow)
        self.assertIn("Suppressing duplicate stale-data issue", workflow)
        self.assertIn("(máximo 120)", workflow)
        self.assertIn("issues.create", workflow)
        self.assertIn("issues.update", workflow)
        self.assertIn("MAX_1H_DATA_AGE_MINUTES = 75.0", engine)

    def test_backtest_override_is_explicit_and_recorded(self):
        source = self._read("scripts/quant_backtest.py")
        self.assertIn('BACKTEST_VERSION = "0.1.1"', source)
        self.assertIn('"--allow-stale-snapshot"', source)
        self.assertIn('"allow_stale_snapshot": allow_stale_snapshot', source)
        self.assertIn('"stale_snapshot_override_used": data_freshness["stale_snapshot_override_used"]', source)

    def test_usdm_connectivity_diagnostic_is_manual_and_secretless(self):
        workflow = self._read(".github/workflows/diagnose-usdm-connectivity.yml")
        self.assertIn("workflow_dispatch:", workflow)
        self.assertNotIn("schedule:", workflow)
        self.assertNotIn("workflow_run:", workflow)
        self.assertNotIn("push:", workflow)
        self.assertNotIn("pull_request:", workflow)
        self.assertNotIn("secrets.", workflow)
        self.assertIn("permissions:\n  contents: read", workflow)
        self.assertIn("https://fapi.binance.com/fapi/v1/time", workflow)
        self.assertIn("https://data.binance.vision/", workflow)
        self.assertIn('method="GET"', workflow)
        self.assertIn("actions/upload-artifact@", workflow)
        self.assertIn("timeout-minutes: 5", workflow)

    def test_usdm_archive_inventory_workflow_is_manual_and_secretless(self):
        workflow = self._read(".github/workflows/inventory-usdm-public-data.yml")
        script = self._read("scripts/inventory_usdm_public_data.py")
        self.assertIn("workflow_dispatch:", workflow)
        self.assertNotIn("schedule:", workflow)
        self.assertNotIn("workflow_run:", workflow)
        self.assertNotIn("push:", workflow)
        self.assertNotIn("pull_request:", workflow)
        self.assertNotIn("secrets.", workflow)
        self.assertIn("permissions:\n  contents: read", workflow)
        self.assertIn("timeout-minutes: 10", workflow)
        self.assertIn("python3 scripts/inventory_usdm_public_data.py", workflow)
        self.assertIn("actions/upload-artifact@", workflow)
        self.assertIn("diagnostics/usdm-public-data-inventory.json", workflow)
        self.assertNotIn("pip install", workflow)
        self.assertNotIn("playwright", workflow.lower())
        self.assertNotIn("chromium", workflow.lower())
        self.assertIn("MAX_REQUESTS = 400", script)
        self.assertIn("MIN_REQUEST_INTERVAL_SECONDS = 1.0", script)
        self.assertIn("MAX_TOTAL_RUNTIME_SECONDS = 10 * 60", script)
        self.assertIn("MAX_ARCHIVE_BYTES = 20 * 1024 * 1024", script)
        self.assertIn(".CHECKSUM", script)
        self.assertIn("urllib.request", script)
        self.assertNotIn("playwright", script.lower())
        self.assertNotIn("chromium", script.lower())
        self.assertNotIn("MAX_TOTAL_PAGES", script)
        self.assertNotIn("?prefix=", script)

    def test_market_data_commit_message_covers_all_four_assets(self):
        workflow = self._read(".github/workflows/update-market-data.yml")
        self.assertIn("Update BTC/ETH/SOL/XRP Spot market data", workflow)


if __name__ == "__main__":
    unittest.main()
