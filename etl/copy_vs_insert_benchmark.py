import io
import json
import os
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

ROOT = Path(__file__).parent.parent
CSV = ROOT / "data_generation" / "output" / "fact_transactions.csv"
OUT = ROOT / "monitoring" / "reports" / "copy_vs_insert_benchmark.json"
N_ROWS = 100_000
COLS = ["account_id", "merchant_id", "method_id", "amount", "currency", "transaction_type",
        "status", "initiated_at", "settled_at", "ip_country", "device_type", "processing_ms"]
DB = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "database": os.getenv("DB_NAME", "payments_db"),
    "user": os.getenv("DB_USER", "payments_user"),
    "password": os.getenv("DB_PASS", "payments_pass"),
}


def rows_of(df):
    return [tuple(None if pd.isna(v) else v for v in r) for r in df.itertuples(index=False)]


def load_copy(cur, df):
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cur.copy_expert(f"COPY bench ({','.join(COLS)}) FROM STDIN WITH CSV NULL '\\N'", buf)


def load_executemany(cur, df):
    sql = f"INSERT INTO bench ({','.join(COLS)}) VALUES ({','.join(['%s'] * len(COLS))})"
    cur.executemany(sql, rows_of(df))


def load_execute_values(cur, df):
    execute_values(cur, f"INSERT INTO bench ({','.join(COLS)}) VALUES %s", rows_of(df), page_size=1000)


def timed(conn, fn, df):
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bench")
        conn.commit()
        start = time.perf_counter()
        fn(cur, df)
        conn.commit()
        seconds = time.perf_counter() - start
        cur.execute("SELECT COUNT(*) FROM bench")
        loaded = cur.fetchone()[0]
    return {"seconds": round(seconds, 2), "rows_loaded": loaded, "rows_per_second": round(loaded / seconds)}


def run():
    df = pd.read_csv(CSV, nrows=N_ROWS, usecols=COLS)[COLS]
    conn = psycopg2.connect(**DB)
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS bench")
        cur.execute("CREATE TABLE bench (LIKE fact_transactions INCLUDING DEFAULTS)")
    conn.commit()

    results = {
        "copy": timed(conn, load_copy, df),
        "insert_executemany": timed(conn, load_executemany, df),
        "insert_execute_values_batched": timed(conn, load_execute_values, df),
    }
    with conn.cursor() as cur:
        cur.execute("DROP TABLE bench")
    conn.commit()
    conn.close()

    c = results["copy"]["seconds"]
    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "rows": N_ROWS,
        "table": "copy of fact_transactions schema without triggers or foreign keys",
        "results": results,
        "copy_vs_executemany": {
            "time_reduction_pct": round((1 - c / results["insert_executemany"]["seconds"]) * 100, 1),
            "speedup_x": round(results["insert_executemany"]["seconds"] / c, 1),
        },
        "copy_vs_batched_insert": {
            "time_reduction_pct": round((1 - c / results["insert_execute_values_batched"]["seconds"]) * 100, 1),
            "speedup_x": round(results["insert_execute_values_batched"]["seconds"] / c, 1),
        },
    }
    OUT.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    return report


if __name__ == "__main__":
    run()
