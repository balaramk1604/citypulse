"""Mission E: reconciliation, quality gate and trusted mart publication."""
from .config import SETTINGS, now, salt
from .warehouse import run_sql_file


class PublishBlocked(Exception):
    pass


def rebuild_trip_state(con, full=False):
    """Incremental: only trips whose events are newer than their stored state (or new)."""
    where = "" if full else """
      LEFT JOIN (SELECT trip_id, COUNT(*) n FROM refined.trip_events GROUP BY 1) c USING (trip_id)
      LEFT JOIN audit_state_counts a USING (trip_id) WHERE a.n IS DISTINCT FROM c.n"""
    con.execute("CREATE TABLE IF NOT EXISTS audit.state_counts (trip_id VARCHAR PRIMARY KEY, n BIGINT)")
    where = where.replace("audit_state_counts", "audit.state_counts")
    con.execute("CREATE OR REPLACE TEMP TABLE affected AS "
                f"SELECT DISTINCT e.trip_id FROM refined.trip_events e {where}")
    run_sql_file(con, "trip_state.sql")
    con.execute("INSERT OR REPLACE INTO audit.state_counts SELECT trip_id, COUNT(*) "
                "FROM refined.trip_events WHERE trip_id IN (SELECT trip_id FROM affected) GROUP BY 1")


def checks(con):
    """Return [(name, actual, threshold)]; a check passes when actual <= threshold."""
    gate = SETTINGS["gate"]
    one = lambda sql: float(con.execute(sql).fetchone()[0] or 0)
    received = one("SELECT SUM(received) FROM audit.processing_runs "
                   "WHERE status <> 'SKIPPED_ALREADY_PROCESSED'")
    rejected = one("SELECT SUM(rejected) FROM audit.processing_runs WHERE status='SUCCESS'")
    payments = one("SELECT COUNT(*) FROM refined.payments")
    orphan = one("SELECT COUNT(*) FROM refined.payments p WHERE NOT EXISTS "
                 "(SELECT 1 FROM refined.trips t WHERE t.trip_id = p.trip_id)")
    duplicate = one("SELECT SUM(duplicate_count) FROM refined.payment_reconciliation")
    billable = one("SELECT COUNT(*) FROM refined.payment_reconciliation WHERE expected > 0")
    mismatch = one("SELECT COUNT(*) FROM refined.payment_reconciliation WHERE expected > 0 "
                   "AND recon_status IN ('UNPAID','PARTIALLY_PAID','OVERPAID')")
    states = one("SELECT COUNT(*) FROM refined.trip_state")
    impossible = one("SELECT COUNT(*) FROM refined.trip_state WHERE sequence_flag <> 'OK'")
    # The immutable ingestion ledger is adjusted only by explicit, audited corrections.
    con.execute("CREATE TABLE IF NOT EXISTS audit.payment_corrections (payment_id VARCHAR PRIMARY KEY, "
                "batch_id VARCHAR, amount DOUBLE, reason VARCHAR, corrected_at TIMESTAMP)")
    delta = abs(one("SELECT SUM(amount_accepted) FROM audit.processing_runs WHERE status='SUCCESS'")
                - one("SELECT SUM(amount) FROM audit.payment_corrections")
                - one("SELECT SUM(amount) FROM refined.payments"))
    unaccounted = one("SELECT SUM(ABS(received-accepted-rejected-duplicate)) FROM audit.processing_runs")
    nonbillable_paid = one("SELECT COUNT(*) FROM refined.payment_reconciliation WHERE expected=0 "
                           "AND sequence_flag = 'OK' AND recon_status <> 'ORPHAN' AND ABS(net_paid) > 0.01")
    # Avoid rounding a percentage before comparison with its configured limit.
    pct = lambda a, b: 100.0 * a / b if b else 0.0
    return [
        ("rejected_pct", pct(rejected, received), gate["max_rejected_pct"]),
        ("orphan_payment_pct", pct(orphan, payments), gate["max_orphan_payment_pct"]),
        ("duplicate_payment_pct", pct(duplicate, payments), gate["max_duplicate_payment_pct"]),
        ("mismatch_trip_pct", pct(mismatch, billable), gate["max_mismatch_trip_pct"]),
        ("impossible_trip_pct", pct(impossible, states), gate["max_impossible_trip_pct"]),
        ("source_to_target_amount_delta", round(delta, 2), gate["max_amount_delta"]),
        ("source_to_target_unaccounted", unaccounted, 0),
        ("nonbillable_payment_count", nonbillable_paid, 0),
    ]


def transform_and_publish(ws, con, run_id, fail_before_mart=False, full_refresh=False):
    """Refined models -> gate -> atomic mart swap. Safe to rerun after any failure."""
    con.execute("BEGIN")
    try:
        rebuild_trip_state(con, full_refresh)
        run_sql_file(con, "reconciliation.sql")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise

    results = checks(con)
    for name, actual, limit in results:
        con.execute("INSERT INTO audit.publish_log VALUES (?,?,?,?,?,?)",
                    [run_id, name, actual, limit, actual <= limit, now()])
    failed = [n for n, a, lim in results if a > lim]
    if failed:
        ws.log("CRITICAL", "mart_publish_blocked", run_id=run_id, failed_checks=failed)
        raise PublishBlocked(", ".join(failed))

    if fail_before_mart:
        raise RuntimeError("Injected failure after refined write, before mart update")

    con.execute("BEGIN")
    try:
        run_sql_file(con, "marts.sql", salt=salt())
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    ws.log("INFO", "mart_published", run_id=run_id)
    return results
