"""Mission A + B: landing zone, data contracts, batch load and streaming consumer."""
import csv
import hashlib
import json
import shutil
from datetime import datetime, timedelta

from . import validation as V
from .config import SETTINGS, now
from .pubsub import Topic
from .warehouse import bulk_load, merge

BATCH_SOURCES = {  # source: (file, table, primary key)
    "vehicles": ("vehicles.csv", "refined.vehicles", "vehicle_id"),
    "drivers": ("drivers.csv", "refined.drivers", "driver_id"),
    "trips": ("trips.csv", "refined.trips", "trip_id"),
    "payments": ("payments.csv", "refined.payments", "payment_id"),
    "incidents": ("service_incidents.csv", "refined.incidents", "incident_id"),
}
STREAM_SOURCES = {"stream": "stream_events.json", "gps": "gps_events.json"}


def columns_of(con, table):
    schema, name = table.split(".")
    return [r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema=? AND "
        "table_name=? ORDER BY ordinal_position", [schema, name]).fetchall()]


def land(ws, con, source, path):
    """Copy a source file unchanged into gcs/raw/ and record its identity and checksum."""
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    batch_id = f"{source}-{digest[:12]}"
    target = (ws.landing / "raw" / f"source={source}" / f"ingestion_date={now()[:10]}"
              / f"batch_id={batch_id}" / path.name)
    known = con.execute("SELECT object_path, state FROM audit.objects WHERE batch_id=?",
                        [batch_id]).fetchone()
    if known:
        return batch_id, ws.landing / known[0], known[1]
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(path, target)
    con.execute("INSERT INTO audit.objects VALUES (?,?,?,?,?,?)",
                [target.relative_to(ws.landing).as_posix(), source, batch_id, digest, now(),
                 "LANDED"])
    return batch_id, target, "LANDED"


def quarantine(ws, con, source, batch_id, rejects):
    """rejects: list of (record_id, reason_code, raw_text). Nothing is silently dropped."""
    if not rejects:
        return
    rows = {}
    for record_id, reason, raw in rejects:
        key = hashlib.sha256(f"{source}|{raw}|{reason}".encode()).hexdigest()
        rows[key] = (key, source, record_id, reason, raw, batch_id, now())
    merge(con, "audit.rejected_events", columns_of(con, "audit.rejected_events"),
          "rejection_key", list(rows.values()))
    path = ws.landing / "quarantine" / f"source={source}" / f"batch_id={batch_id}" / "rejected.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for record_id, reason, raw in rejects:
            f.write(json.dumps({"record_id": record_id, "reason_code": reason, "raw": raw}) + "\n")


def load_raw(con, source, batch_id, lines):
    stamp = now()
    rows = [(source, batch_id, i, text, stamp) for i, text in enumerate(lines, 1)]
    merge_cols = columns_of(con, "raw.records")
    stage = bulk_load(con, "raw.records", merge_cols, rows)
    con.execute(f"INSERT OR IGNORE INTO raw.records SELECT * FROM {stage}")


def record_run(con, run_id, source, batch_id, stats, status="SUCCESS"):
    con.execute("INSERT INTO audit.processing_runs VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                [run_id, source, batch_id, stats["received"], stats["accepted"],
                 stats["rejected"], stats["duplicate"], stats["late"], stats["amount"],
                 status, now()])


def ingest_batch(ws, con, run_id, source, path=None):
    """Batch CSV: land -> raw -> validate -> idempotent merge into refined."""
    filename, table, key = BATCH_SOURCES[source]
    batch_id, obj, state = land(ws, con, source, path or ws.source / filename)
    with open(obj, newline="", encoding="utf-8") as f:
        records = list(csv.DictReader(f))
    stats = dict(received=len(records), accepted=0, rejected=0, duplicate=0, late=0, amount=0.0)
    if state == "PROCESSED":                      # same object again: nothing to redo
        stats["duplicate"] = len(records)
        record_run(con, run_id, source, batch_id, stats, "SKIPPED_ALREADY_PROCESSED")
        return stats

    cols = columns_of(con, table)
    good, rejects = {}, []
    con.execute("BEGIN")
    try:
        load_raw(con, source, batch_id, [json.dumps(r) for r in records])
        for rec in records:
            reason = None
            if source == "payments":
                rec_clean, reason = V.validate_payment(rec)
            elif not rec.get(key):
                reason = "MISSING_FIELD"
            elif source == "trips" and not V.parse_time(rec.get("booking_time")):
                reason = "BAD_TIMESTAMP"
            else:
                rec_clean = rec
            if reason:
                rejects.append((rec.get(key), reason, json.dumps(rec)))
                continue
            rec_clean["batch_id"] = batch_id
            good.setdefault(rec_clean[key], [rec_clean.get(c) for c in cols])
        existing = {r[0] for r in con.execute(f"SELECT {key} FROM {table}").fetchall()}
        stats["accepted"] = merge(con, table, cols, key, list(good.values()))
        stats["rejected"] = len(rejects)
        stats["duplicate"] = len(records) - len(rejects) - stats["accepted"]
        if source == "payments":
            stats["amount"] = round(sum(r[cols.index("amount")] for k, r in good.items()
                                        if k not in existing), 2)
        quarantine(ws, con, source, batch_id, rejects)
        con.execute("UPDATE audit.objects SET state='PROCESSED' WHERE batch_id=?", [batch_id])
        record_run(con, run_id, source, batch_id, stats)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    ws.log("INFO", "batch_loaded", source=source, batch_id=batch_id, **stats)
    return stats


class Watermark:
    """Event-time watermark, as Dataflow would track it.

    ON_TIME       the 5-minute window is still open
    LATE_UPDATED  window closed but within allowed lateness: the live window is updated
    TOO_LATE      beyond allowed lateness: kept in refined data, live window unchanged,
                  corrected by backfill (the marts recompute from refined tables)
    """

    def __init__(self):
        self.max_event_time = datetime.min + timedelta(days=1)
        self.size = SETTINGS["window_minutes"] * 60
        self.delay = timedelta(seconds=SETTINGS["watermark_delay_seconds"])
        self.lateness = timedelta(seconds=SETTINGS["allowed_lateness_seconds"])

    def window_start(self, t):
        return t - timedelta(seconds=(t.minute * 60 + t.second) % self.size,
                             microseconds=t.microsecond)

    def classify(self, t):
        watermark = self.max_event_time - self.delay
        window_end = self.window_start(t) + timedelta(seconds=self.size)
        self.max_event_time = max(self.max_event_time, t)
        if window_end > watermark:
            return "ON_TIME"
        return "LATE_UPDATED" if window_end + self.lateness > watermark else "TOO_LATE"


def ingest_stream(ws, con, run_id, kind, path=None, pull_size=20000, crash_after_pulls=None):
    """Publish a landed file to a topic, then consume it with validation and dedup."""
    batch_id, obj, _ = land(ws, con, kind, path or ws.source / STREAM_SOURCES[kind])
    lines = obj.read_text(encoding="utf-8").splitlines()
    topic = Topic(f"{kind}-events", SETTINGS["max_delivery_attempts"])
    for line in lines:
        topic.publish(line)

    con.execute("BEGIN")
    load_raw(con, kind, batch_id, lines)
    con.execute("COMMIT")

    validator = V.validate_gps if kind == "gps" else V.validate_stream
    tables = ["refined.gps_events"] if kind == "gps" else ["refined.trip_events", "refined.payments"]
    cols = {t: columns_of(con, t) for t in tables}
    wm, seen = Watermark(), set()
    total = dict(received=len(lines), accepted=0, rejected=0, duplicate=0, late=0, amount=0.0)
    affected, pulls = set(), 0

    while topic.backlog:
        rows = {t: [] for t in tables}
        rejects, windows = [], {}
        stats = dict(accepted=0, rejected=0, duplicate=0, late=0, amount=0.0)
        processing_time = now()
        for msg in topic.pull(pull_size):
            rec = V.parse_json(msg[0])
            if rec is None:                       # poison message: retry, then dead-letter
                topic.nack(msg, "MALFORMED_JSON")
                continue
            clean, reason = validator(rec)
            if reason:
                rejects.append((rec.get("event_id"), reason, msg[0]))
                continue
            if clean["event_id"] in seen:
                stats["duplicate"] += 1
                continue
            seen.add(clean["event_id"])
            etype = clean.get("event_type", "GPS")
            if etype == "PAYMENT":
                p = {**clean["payload"], "batch_id": batch_id}
                rows["refined.payments"].append([p.get(c) for c in cols["refined.payments"]])
                continue
            event_time = V.parse_time(clean["event_time"])
            lateness = wm.classify(event_time)
            flat = {**clean, **clean.get("payload", {}), "processing_time": processing_time,
                    "lateness": lateness, "batch_id": batch_id}
            table = tables[0]
            rows[table].append([flat.get(c) for c in cols[table]])
            if etype == "TRIP_STATUS":
                affected.add(flat["trip_id"])

        con.execute("BEGIN")
        try:
            for table in tables:
                key = "payment_id" if table == "refined.payments" else "event_id"
                c = cols[table]
                unique = {r[c.index(key)]: r for r in rows[table]}
                stored = set()
                if unique:          # only genuinely new keys may touch windows, counts and money
                    stage = bulk_load(con, table, [key], [[k] for k in unique])
                    stored = {r[0] for r in con.execute(
                        f"SELECT {key} FROM {stage} JOIN {table} USING ({key})").fetchall()}
                new = [r for k, r in unique.items() if k not in stored]
                inserted = merge(con, table, c, key, new)
                stats["accepted"] += inserted
                stats["duplicate"] += len(rows[table]) - inserted
                if table == "refined.payments":
                    stats["amount"] += sum(float(r[c.index("amount")]) for r in new)
                    continue
                for r in new:
                    state = r[c.index("lateness")]
                    stats["late"] += state != "ON_TIME"
                    if table == "refined.gps_events" and state != "TOO_LATE":
                        w = wm.window_start(V.parse_time(r[c.index("event_time")]))
                        n, late = windows.get(w, (0, 0))
                        windows[w] = (n + 1, late + (state == "LATE_UPDATED"))
            if windows:
                stage = bulk_load(con, "refined.gps_windows",
                                  ["window_start", "events", "late_updates"],
                                  [(w, n, late) for w, (n, late) in windows.items()])
                con.execute(f"INSERT INTO refined.gps_windows SELECT * FROM {stage} "
                            "ON CONFLICT (window_start) DO UPDATE SET "
                            "events = gps_windows.events + excluded.events, "
                            "late_updates = gps_windows.late_updates + excluded.late_updates")
            quarantine(ws, con, kind, batch_id, rejects)
            con.execute("COMMIT")                 # acknowledge only after commit
        except Exception:
            con.execute("ROLLBACK")
            raise
        stats["rejected"] = len(rejects)
        for k, v in stats.items():
            total[k] += v
        pulls += 1
        if crash_after_pulls == pulls:
            raise RuntimeError("Injected consumer crash")

    dead = [(None, reason, data) for data, reason in topic.dead_letter]
    quarantine(ws, con, f"{kind}-dead-letter", batch_id, dead)
    total["rejected"] += len(dead)
    total["amount"] = round(total["amount"], 2)
    con.execute("UPDATE audit.objects SET state='PROCESSED' WHERE batch_id=?", [batch_id])
    record_run(con, run_id, kind, batch_id, total)
    ws.log("INFO", "stream_consumed", source=kind, batch_id=batch_id,
           dead_lettered=len(dead), **total)
    return total
