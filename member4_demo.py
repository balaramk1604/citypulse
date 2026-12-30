"""Isolated synthetic payment incident with exact mart snapshot and audited recovery."""
import csv
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from citypulse import ingest
from citypulse.config import ROOT, Workspace, now
from citypulse.generate import generate, write_csv
from citypulse.pipeline import run_pipeline
from citypulse.quality import PublishBlocked, transform_and_publish
from citypulse.warehouse import connect


def snapshot(con):
    rows = con.execute('SELECT * FROM mart.revenue_daily_zone ORDER BY business_date,pickup_zone').fetchall()
    return {'rows': len(rows), 'net_revenue': round(sum(r[4] for r in rows), 2),
            'sha256': hashlib.sha256(json.dumps(rows, default=str).encode()).hexdigest(),
            'refined_payment_count': con.execute('SELECT COUNT(*) FROM refined.payments').fetchone()[0]}


def mart_equal(a, b):
    return all(a[k] == b[k] for k in ('rows', 'net_revenue', 'sha256'))


def demonstrate(base):
    ws = Workspace(base)
    generate(ws, trips=2000, gps=4000)
    run_pipeline(ws, verbose=False)
    con = connect(ws)
    try:
        before = snapshot(con)
        with (ws.source / 'payments.csv').open(newline='', encoding='utf-8') as f:
            payments = list(csv.DictReader(f))
        # Only inject fresh business duplicates and clearly unknown trip IDs.
        bad = [{**p, 'payment_id': f'M4-DUP-{i}'} for i, p in enumerate(payments[:80])]
        bad += [{**payments[0], 'payment_id': f'M4-ORPH-{i}', 'trip_id': f'T8{i:05d}',
                 'transaction_reference': f'M4-ORPH-{i}'} for i in range(40)]
        path = ws.source / 'member4_bad_payments.csv'
        write_csv(path, bad)
        stats = ingest.ingest_batch(ws, con, 'member4-inject', 'payments', path)
        batch = con.execute("SELECT batch_id FROM audit.processing_runs WHERE run_id='member4-inject'").fetchone()[0]
        try:
            transform_and_publish(ws, con, 'member4-blocked')
        except PublishBlocked as exc:
            blocked = str(exc)
        else:
            raise AssertionError('Expected revenue gate to block publication')
        after = snapshot(con)
        failed = con.execute("SELECT check_name,actual,threshold FROM audit.publish_log WHERE run_id='member4-blocked' AND NOT passed ORDER BY check_name").fetchall()
        assert mart_equal(before, after), 'Revenue mart changed after failed reconciliation'
        assert after['refined_payment_count'] == before['refined_payment_count'] + stats['accepted']
        # Controlled correction of *this isolated injected batch only*. Preserve landing/raw,
        # quarantine and correction ledger. No modification of real source data.
        rows = con.execute('SELECT payment_id, amount, to_json(p) FROM refined.payments p WHERE batch_id=? ORDER BY payment_id', [batch]).fetchall()
        assert len(rows) == stats['accepted'] and all(r[0].startswith('M4-') for r in rows)
        con.execute('BEGIN')
        try:
            ingest.quarantine(ws, con, 'payments', batch,
                              [(pid, 'DEMO_RECONCILIATION_CORRECTION', raw) for pid, _, raw in rows])
            con.executemany('INSERT INTO audit.payment_corrections VALUES (?,?,?,?,?)',
                            [(pid, batch, amount, 'Isolated synthetic incident reversal', now()) for pid, amount, _ in rows])
            con.execute('DELETE FROM refined.payments WHERE batch_id=?', [batch])
            con.execute('COMMIT')
        except Exception:
            con.execute('ROLLBACK')
            raise
        checks = transform_and_publish(ws, con, 'member4-recovered')
        recovered = snapshot(con)
        assert mart_equal(before, recovered) and recovered['refined_payment_count'] == before['refined_payment_count']
        audit = {'raw_records_retained': con.execute('SELECT COUNT(*) FROM raw.records WHERE batch_id=?',[batch]).fetchone()[0],
                 'quarantined': con.execute('SELECT COUNT(*) FROM audit.rejected_events WHERE batch_id=?',[batch]).fetchone()[0],
                 'corrections': con.execute('SELECT COUNT(*) FROM audit.payment_corrections WHERE batch_id=?',[batch]).fetchone()[0]}
        assert audit['raw_records_retained'] == len(bad) and audit['quarantined'] == audit['corrections'] == len(rows)
        return {'passed': True, 'mode': 'local synthetic DuckDB', 'injected': stats,
                'blocked_by': blocked, 'failed_checks': failed, 'before': before, 'blocked': after,
                'recovered': recovered, 'recovery_checks': checks, 'audit': audit}
    finally:
        con.close()


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        result = demonstrate(tmp)
    out = ROOT / 'workspace' / 'outputs' / 'evidence' / 'member4_recovery.json'
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))
