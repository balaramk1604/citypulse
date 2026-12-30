"""Mission F + monitoring: run analytics, export CSVs, curated files, alerts and dashboard."""
import csv
import html

from .warehouse import SQL_DIR, connect


def run_analytics(ws, preview=60):
    con = connect(ws)
    out = ws.outputs / "analytics"
    out.mkdir(exist_ok=True)
    sections = []
    for path in sorted((SQL_DIR / "analytics").glob("*.sql")):
        cur = con.execute(path.read_text(encoding="utf-8"))
        header, rows = [d[0] for d in cur.description], cur.fetchall()
        with open(out / f"{path.stem}.csv", "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows([header, *rows])
        sections.append((path.stem, header, rows[:preview], len(rows)))
        print(f"  {path.stem:36s} {len(rows):>5} rows")

    curated = ws.landing / "curated"
    for table in ("refined.trips", "refined.payments", "refined.gps_events", "refined.trip_events"):
        d = curated / f"source={table.split('.')[1]}"
        d.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY {table} TO '{(d / 'data.parquet').as_posix()}' (FORMAT PARQUET)")

    alerts = evaluate_alerts(con)
    for a in alerts:
        ws.log("WARNING" if a[2] else "INFO", "alert_check", name=a[0], value=a[1], firing=a[2])
    sections.insert(0, ("alerts", ["alert", "value", "firing"], alerts, len(alerts)))
    write_dashboard(ws, sections)
    con.close()
    print(f"  Dashboard: {ws.outputs / 'dashboard.html'}")


def evaluate_alerts(con):
    """Local equivalent of the Cloud Monitoring policies in gcp/terraform/main.tf."""
    one = lambda sql: con.execute(sql).fetchone()[0] or 0
    dead = one("SELECT COUNT(*) FROM audit.rejected_events WHERE source LIKE '%dead-letter'")
    failed = one("SELECT COUNT(*) FROM audit.publish_log WHERE NOT passed")
    pending = one("SELECT COUNT(*) FROM audit.objects WHERE state <> 'PROCESSED'")
    p95 = round(one("SELECT quantile_cont(date_diff('second', event_time, publish_time), 0.95) "
                    "FROM refined.gps_events"), 1)
    return [("dead_letter_messages", dead, dead > 0),
            ("failed_quality_checks", failed, failed > 0),
            ("unprocessed_objects_backlog", pending, pending > 0),
            ("gps_p95_latency_sec", p95, p95 > 300)]


def write_dashboard(ws, sections):
    parts = ["<!doctype html><meta charset='utf-8'><title>CityPulse operations</title>",
             "<style>body{font:14px system-ui,sans-serif;margin:24px;color:#1b1f24}"
             "h2{margin-top:32px}table{border-collapse:collapse;display:block;max-height:360px;"
             "overflow:auto}th,td{border:1px solid #d0d7de;padding:4px 10px;text-align:left}"
             "th{background:#f1f4f8;position:sticky;top:0}</style>",
             "<h1>CityPulse operations (synthetic data)</h1>"]
    for name, header, rows, total in sections:
        parts.append(f"<h2>{html.escape(name)}</h2><p>showing {len(rows)} of {total} rows</p><table><tr>")
        parts += [f"<th>{html.escape(h)}</th>" for h in header]
        parts.append("</tr>")
        for row in rows:
            parts.append("<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in row) + "</tr>")
        parts.append("</table>")
    (ws.outputs / "dashboard.html").write_text("".join(parts), encoding="utf-8")
