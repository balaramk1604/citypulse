"""Mission G: simulated IAM boundaries and a partition-pruning cost estimate.

This is a demonstration of the access design, NOT a security control. The real boundary
is BigQuery IAM (gcp/terraform/main.tf).
"""
import json
import re

from .config import ROOT
from .warehouse import connect

POLICY = json.loads((ROOT / "config" / "iam_policy.json").read_text(encoding="utf-8"))
DATASETS = ("raw", "refined", "mart", "audit")


def authorise(role, sql):
    """Return (allowed, reason) for a single SQL statement run as `role`."""
    text = re.sub(r"'[^']*'", "''", sql).strip().rstrip(";").lower().replace('"', "").replace("`", "")
    if ";" in text:
        return False, "only one statement allowed"
    used = {d for d in DATASETS if re.search(rf"\b{d}\s*\.", text)}
    if not used:
        return False, "tables must be dataset-qualified"
    action = "read" if text.startswith(("select", "with")) else "write"
    denied = used - set(POLICY.get(role, {}).get(action, []))
    if denied:
        return False, f"{role} has no {action} access to {sorted(denied)}"
    return True, "allowed"


def estimate_bytes(con, table, columns, where=""):
    """BigQuery logical-size rules: STRING = 2 + length, FLOAT/INT/TIMESTAMP = 8 bytes."""
    types = dict(con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema || '.' || table_name = ?", [table]).fetchall())
    terms = [f"COALESCE(2 + strlen({c}), 0)" if types[c] == "VARCHAR" else "8" for c in columns]
    return con.execute(f"SELECT COALESCE(SUM({' + '.join(terms)}), 0) FROM {table} {where}").fetchone()[0]


def governance_report(ws):
    con = connect(ws)
    lines = ["# Governance and cost evidence (local simulation)", "", "## Access tests", "",
             "| role | statement | result |", "|---|---|---|"]
    tests = [("sa-analytics", "SELECT * FROM mart.revenue_daily_zone"),
             ("sa-analytics", "SELECT * FROM raw.records"),
             ("sa-analytics", "DELETE FROM raw.records"),
             ("sa-analytics", "UPDATE mart.fact_trip SET current_status='X'"),
             ("sa-ingestion", "SELECT * FROM mart.fact_trip"),
             ("sa-processing", "SELECT * FROM refined.trips")]
    for role, sql in tests:
        ok, reason = authorise(role, sql)
        lines.append(f"| {role} | `{sql}` | {'ALLOW' if ok else 'DENY: ' + reason} |")

    cols = ["trip_id", "vehicle_id", "event_time", "latitude", "longitude"]
    day = con.execute("SELECT CAST(MIN(event_time) AS DATE) FROM refined.gps_events").fetchone()[0]
    full = estimate_bytes(con, "refined.gps_events", cols)
    pruned = estimate_bytes(con, "refined.gps_events", cols,
                            f"WHERE CAST(event_time AS DATE) = DATE '{day}'")
    lines += ["", "## Partition-pruning estimate (refined.gps_events, 5 columns)", "",
              f"- Broad scan: {full:,} bytes",
              f"- One-day partition filter ({day}): {pruned:,} bytes",
              f"- Reduction: {100 * (1 - pruned / full):.1f}%", "",
              "Estimate from BigQuery logical type sizes. In a real project capture the figure with",
              "`bq query --dry_run` using gcp/bigquery/04_cost_comparison.sql."]
    (ws.outputs / "governance_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    con.close()
    print(f"  Access tests run; partition filter scans {100 * pruned / full:.1f}% of the bytes")
