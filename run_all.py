"""One command: generate data, run the pipeline, analytics, governance and failure drills.

    python run_all.py            full run (25k trips)
    python run_all.py --small    quick run (3k trips)
"""
import shutil
import sys

try:
    import duckdb  # noqa: F401
except ImportError:
    sys.exit("duckdb is missing. Run:  python -m pip install -r requirements.txt")

from citypulse.config import Workspace
from citypulse.generate import generate
from citypulse.governance import governance_report
from citypulse.pipeline import run_pipeline
from citypulse.reporting import run_analytics
from failure_drills import run_all_drills


def main():
    small = "--small" in sys.argv
    ws = Workspace()
    shutil.rmtree(ws.base, ignore_errors=True)
    ws = Workspace()
    print("1/5 Generating synthetic data")
    print("  ", generate(ws, trips=3000 if small else None, gps=6000 if small else None))
    print("2/5 Running pipeline")
    run_pipeline(ws)
    print("3/5 Analytics")
    run_analytics(ws)
    print("4/5 Governance and cost")
    governance_report(ws)
    print("5/5 Failure drills")
    ok = run_all_drills()
    print("\nDONE. Open workspace/outputs/dashboard.html" if ok else "\nSome drills FAILED.")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
