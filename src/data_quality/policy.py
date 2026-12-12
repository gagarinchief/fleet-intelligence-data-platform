import json
from dataclasses import dataclass
from pathlib import Path

CONFIG = json.loads(Path("config/quality.json").read_text())


@dataclass(frozen=True)
class Result:
    dataset: str
    name: str
    total: int
    failed: int

    @property
    def policy(self):
        severity, threshold = CONFIG["policy"][self.name]
        if self.dataset in ("telemetry", "diagnostics") and severity == "error":
            threshold = CONFIG["stream_error_threshold_pct"]
        if severity not in ("warning", "error") or not 0 <= threshold <= 100:
            raise ValueError(f"Bad policy: {self.name}")
        return severity, threshold

    @property
    def status(self):
        severity, threshold = self.policy
        if not 0 <= self.failed <= self.total:
            raise ValueError("Invalid quality counts")
        if not self.failed:
            return "PASS"
        if self.failed * 100 <= threshold * self.total:
            return "WARN"
        return "WARN" if severity == "warning" else "FAIL"

    def record(self, run_id):
        return (run_id, self.dataset, self.name, self.total, self.failed, *self.policy, self.status)
