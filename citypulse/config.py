"""Paths, settings and structured logging (local stand-in for Cloud Logging)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SETTINGS = json.loads((ROOT / "config" / "settings.json").read_text(encoding="utf-8"))


class Workspace:
    """All generated files live under one folder, so drills can use isolated copies."""

    def __init__(self, base=None):
        self.base = Path(base) if base else ROOT / "workspace"
        self.source = self.base / "source"        # synthetic "source systems"
        self.landing = self.base / "gcs"          # simulated Cloud Storage bucket
        self.outputs = self.base / "outputs"
        self.db = self.base / "warehouse.duckdb"  # simulated BigQuery
        for p in (self.source, self.landing, self.outputs):
            p.mkdir(parents=True, exist_ok=True)

    def log(self, severity, event, **fields):
        """Append one JSON log line (same shape as a Cloud Logging jsonPayload)."""
        row = {"timestamp": now(), "severity": severity, "event": event, **fields}
        with open(self.outputs / "pipeline_log.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(row, default=str) + "\n")
        if severity in ("ERROR", "CRITICAL"):
            print(f"  [{severity}] {event} {fields}")


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds")


def salt():
    """Pseudonymisation salt. Deployed: Secret Manager. Local: environment variable."""
    return os.environ.get("CITYPULSE_SALT", "local-demo-salt-not-a-secret")
