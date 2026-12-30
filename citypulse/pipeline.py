"""Orchestration (local stand-in for Cloud Composer): ordered stages with retries."""
import time
import uuid

from . import ingest
from .quality import PublishBlocked, transform_and_publish
from .warehouse import connect


def with_retries(ws, name, fn, attempts=3):
    for i in range(1, attempts + 1):
        try:
            return fn()
        except PublishBlocked:
            raise                               # a data problem: retrying cannot help
        except Exception as exc:
            ws.log("ERROR", "stage_failed", stage=name, attempt=i, error=str(exc))
            if i == attempts:
                raise
            time.sleep(0.2 * 2 ** i)


def run_pipeline(ws, verbose=True):
    con = connect(ws)
    run_id = uuid.uuid4().hex[:10]
    say = print if verbose else (lambda *a, **k: None)
    try:
        stages = [(s, lambda s=s: ingest.ingest_batch(ws, con, run_id, s))
                  for s in ingest.BATCH_SOURCES]
        stages += [(k, lambda k=k: ingest.ingest_stream(ws, con, run_id, k))
                   for k in ingest.STREAM_SOURCES]
        for name, fn in stages:
            s = with_retries(ws, name, fn)
            say(f"  {name:10s} received={s['received']:>7} accepted={s['accepted']:>7} "
                f"rejected={s['rejected']:>5} duplicate={s['duplicate']:>6} late={s['late']:>5}")
        results = with_retries(ws, "transform_publish",
                               lambda: transform_and_publish(ws, con, run_id))
        for name, actual, limit in results:
            say(f"  gate {name:32s} {actual:>8} <= {limit}")
        say("  Trusted marts published.")
    finally:
        con.close()
    return run_id
