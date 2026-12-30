"""Mandatory failure-injection drills. Each runs on a fresh copy and saves evidence."""
import csv
import json
import shutil
import sys
from datetime import datetime, timedelta

from citypulse import ingest
from citypulse.config import ROOT, Workspace
from citypulse.generate import generate, write_csv, write_jsonl
from citypulse.quality import PublishBlocked, rebuild_trip_state, transform_and_publish
from citypulse.warehouse import connect

BASE = ROOT / "workspace" / "drills"
EVIDENCE = ROOT / "workspace" / "outputs" / "evidence"


def fresh(name, load=True, publish=True):
    """New isolated workspace with a small synthetic dataset already ingested."""
    shutil.rmtree(BASE / name, ignore_errors=True)
    ws = Workspace(BASE / name)
    generate(ws, trips=2000, gps=4000)
    con = connect(ws)
    if load:
        for s in ingest.BATCH_SOURCES:
            ingest.ingest_batch(ws, con, "base", s)
        for k in ingest.STREAM_SOURCES:
            ingest.ingest_stream(ws, con, "base", k)
        if publish:
            transform_and_publish(ws, con, "base")
    return ws, con


def totals(con):
    q = lambda s: con.execute(s).fetchone()
    return {"trip_events": q("SELECT COUNT(*) FROM refined.trip_events")[0],
            "gps_events": q("SELECT COUNT(*) FROM refined.gps_events")[0],
            "payments": q("SELECT COUNT(*) FROM refined.payments")[0],
            "payment_amount": round(q("SELECT SUM(amount) FROM refined.payments")[0], 2),
            "mart_trips": q("SELECT COUNT(*) FROM mart.fact_trip")[0],
            "net_revenue": round(q("SELECT SUM(net_revenue) FROM mart.revenue_daily_zone")[0], 2),
            "demand_bookings": q("SELECT SUM(bookings) FROM mart.demand_5min")[0],
            "window_events": q("SELECT SUM(events) FROM refined.gps_windows")[0]}


def envelope(event_id, when, published, payload, kind="TRIP_STATUS"):
    return {"event_id": event_id, "event_type": kind, "event_time": when.isoformat(),
            "publish_time": published.isoformat(), "schema_version": "1.0", "payload": payload}


def drill_1_duplicate_replay():
    ws, con = fresh("d1")
    before = totals(con)
    replays = []
    for i in range(3):
        for k in ingest.STREAM_SOURCES:
            replays.append(ingest.ingest_stream(ws, con, f"replay{i}", k))
    transform_and_publish(ws, con, "after")
    after = totals(con)
    return before == after and all(r["accepted"] == 0 for r in replays), \
        {"before": before, "after_three_replays": after}


def drill_2_out_of_order():
    ws, con = fresh("d2")
    trip, completed = con.execute(
        "SELECT trip_id, completed_at FROM refined.trip_state WHERE current_status='COMPLETED' "
        "AND sequence_flag='OK' ORDER BY trip_id LIMIT 1").fetchone()
    stale = envelope("E-STALE-1", completed - timedelta(seconds=200),
                     completed + timedelta(minutes=30),
                     {"trip_id": trip, "status": "ARRIVED", "source_sequence": 3})
    path = ws.source / "stale.json"
    write_jsonl(path, [stale])
    ingest.ingest_stream(ws, con, "d2", "stream", path)
    transform_and_publish(ws, con, "after")
    status = con.execute("SELECT current_status FROM refined.trip_state WHERE trip_id=?",
                         [trip]).fetchone()[0]
    return status == "COMPLETED", {"trip_id": trip, "delivered_after_completion": "ARRIVED",
                                   "final_status": status}


def drill_3_late_gps():
    ws, con = fresh("d3")
    last = con.execute("SELECT MAX(event_time) FROM refined.gps_events").fetchone()[0]
    old = last - timedelta(hours=2)
    base = {"trip_id": "T000001", "vehicle_id": "V0001", "latitude": 12.97, "longitude": 77.59,
            "speed_kmph": 20, "heading": 90, "device_id": "DEV0001", "schema_version": "1.0"}
    # first a current event (advances the watermark), then a 2-hour-old one
    events = [{**base, "event_id": "G-NOW", "event_time": last.isoformat(),
               "publish_time": last.isoformat()},
              {**base, "event_id": "G-LATE", "event_time": old.isoformat(),
               "publish_time": last.isoformat()}]
    path = ws.source / "late.json"
    write_jsonl(path, events)
    bucket = old.replace(minute=old.minute - old.minute % 5, second=0, microsecond=0)
    live = lambda: (con.execute("SELECT events FROM refined.gps_windows WHERE window_start=?",
                                [bucket]).fetchone() or [0])[0]
    before = live()
    ingest.ingest_stream(ws, con, "d3", "gps", path)
    lateness = con.execute("SELECT lateness FROM refined.gps_events WHERE event_id='G-LATE'").fetchone()[0]
    after_stream = live()
    # controlled backfill: recompute the affected window from refined events
    con.execute("INSERT OR REPLACE INTO refined.gps_windows "
                "SELECT ?, COUNT(*), COUNT(*) FILTER (WHERE lateness <> 'ON_TIME') "
                "FROM refined.gps_events WHERE event_time >= ? AND event_time < ?",
                [bucket, bucket, bucket + timedelta(minutes=5)])
    after_backfill = live()
    ok = lateness == "TOO_LATE" and after_stream == before and after_backfill == before + 1
    return ok, {"classification": lateness, "window": str(bucket), "before": before,
                "after_stream": after_stream, "after_backfill": after_backfill}


def drill_4_poison_message():
    ws, con = fresh("d4")
    last = con.execute("SELECT MAX(event_time) FROM refined.gps_events").fetchone()[0]
    good = {"event_id": "G-GOOD", "trip_id": "T000001", "vehicle_id": "V0001",
            "event_time": last.isoformat(), "publish_time": last.isoformat(), "latitude": 12.97,
            "longitude": 77.59, "speed_kmph": 20, "heading": 90, "device_id": "DEV0001",
            "schema_version": "1.0"}
    path = ws.source / "poison.json"
    write_jsonl(path, ['{"event_id": "BROKEN', {**good, "event_id": "G-BADGEO", "latitude": 999}, good])
    stats = ingest.ingest_stream(ws, con, "d4", "gps", path)
    reasons = con.execute("SELECT source, reason_code FROM audit.rejected_events "
                          "WHERE batch_id LIKE 'gps-%' AND (raw_record LIKE '%BROKEN\"' OR "
                          "raw_record LIKE '{\"event_id\": \"BROKEN' OR raw_record LIKE '%G-BADGEO%') "
                          "ORDER BY 1, 2").fetchall()
    ok = stats["accepted"] == 1 and ("gps-dead-letter", "MALFORMED_JSON") in reasons \
        and ("gps", "COORDINATES_OUT_OF_RANGE") in reasons
    return ok, {"stats": stats, "quarantine_reasons": sorted(set(reasons))}


def drill_5_partial_load():
    ws, con = fresh("d5", publish=False)
    try:
        transform_and_publish(ws, con, "crash", fail_before_mart=True)
        return False, {"error": "failure was not injected"}
    except RuntimeError as exc:
        error = str(exc)
    marts = con.execute("SELECT COUNT(*) FROM information_schema.tables "
                        "WHERE table_schema='mart'").fetchone()[0]
    transform_and_publish(ws, con, "rerun1")
    first = totals(con)
    transform_and_publish(ws, con, "rerun2", full_refresh=True)
    second = totals(con)
    dupes = con.execute("SELECT COUNT(*) - COUNT(DISTINCT trip_id) FROM mart.fact_trip").fetchone()[0]
    return marts == 0 and first == second and dupes == 0, \
        {"error": error, "mart_tables_after_crash": marts, "rerun": first,
         "second_rerun": second, "duplicate_rows": dupes}


def drill_6_payment_mismatch():
    ws, con = fresh("d6")
    before = totals(con)
    with open(ws.source / "payments.csv", newline="", encoding="utf-8") as f:
        originals = list(csv.DictReader(f))
    bad = [{**p, "payment_id": p["payment_id"] + "-DUP"} for p in originals[:80]]
    bad += [{**originals[0], "payment_id": f"ORPHAN-{i}", "trip_id": f"T8{i:05d}",
             "transaction_reference": f"X{i}"} for i in range(40)]
    path = ws.source / "payments_bad.csv"
    write_csv(path, bad)
    ingest.ingest_batch(ws, con, "d6", "payments", path)
    try:
        transform_and_publish(ws, con, "blocked")
        blocked = ""
    except PublishBlocked as exc:
        blocked = str(exc)
    after = totals(con)
    ok = bool(blocked) and after["net_revenue"] == before["net_revenue"]
    return ok, {"blocked_by": blocked, "trusted_revenue_before": before["net_revenue"],
                "trusted_revenue_after": after["net_revenue"]}


DRILLS = [drill_1_duplicate_replay, drill_2_out_of_order, drill_3_late_gps,
          drill_4_poison_message, drill_5_partial_load, drill_6_payment_mismatch]


def run_all_drills():
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    summary = ["# Failure-injection evidence", "", f"Run at {datetime.now():%Y-%m-%d %H:%M}", "",
               "| drill | result |", "|---|---|"]
    passed = True
    for fn in DRILLS:
        ok, evidence = fn()
        passed &= ok
        (EVIDENCE / f"{fn.__name__}.json").write_text(
            json.dumps({"passed": ok, **evidence}, indent=2, default=str), encoding="utf-8")
        summary.append(f"| {fn.__name__} | {'PASS' if ok else 'FAIL'} |")
        print(f"  {'PASS' if ok else 'FAIL'}  {fn.__name__}")
    (EVIDENCE / "SUMMARY.md").write_text("\n".join(summary) + "\n", encoding="utf-8")
    return passed


if __name__ == "__main__":
    sys.exit(0 if run_all_drills() else 1)
