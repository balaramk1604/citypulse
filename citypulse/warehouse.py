"""DuckDB helpers (the local BigQuery)."""
import csv
import tempfile
from pathlib import Path

import duckdb

from .config import ROOT

SQL_DIR = ROOT / "sql" / "local"


def connect(ws):
    con = duckdb.connect(str(ws.db))
    con.execute((SQL_DIR / "schema.sql").read_text(encoding="utf-8"))
    return con


def run_sql_file(con, name, **params):
    sql = (SQL_DIR / name).read_text(encoding="utf-8")
    for key, value in params.items():
        sql = sql.replace("{" + key + "}", str(value).replace("'", "''"))
    con.execute(sql)


def bulk_load(con, table, columns, rows):
    """Fast load into a temp staging table shaped like `table`. Returns the staging name."""
    stage = "stg_" + table.replace(".", "_")
    con.execute(f"CREATE OR REPLACE TEMP TABLE {stage} AS SELECT {', '.join(columns)} "
                f"FROM {table} LIMIT 0")
    if not rows:
        return stage
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "stage.csv"
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            for row in rows:
                w.writerow(["\\N" if v in (None, "") else v for v in row])
        con.execute(f"COPY {stage} FROM '{path.as_posix()}' "
                    "(HEADER false, DELIMITER ',', QUOTE '\"', ESCAPE '\"', NULLSTR '\\N')")
    return stage


def merge(con, table, columns, key, rows):
    """Idempotent insert of new business keys (BigQuery: MERGE ... WHEN NOT MATCHED).

    `rows` must already be unique on `key`. Returns the number of rows actually inserted.
    """
    stage = bulk_load(con, table, columns, rows)
    before = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    con.execute(f"INSERT INTO {table} ({', '.join(columns)}) SELECT * FROM {stage} s "
                f"WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE t.{key} = s.{key})")
    return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] - before
