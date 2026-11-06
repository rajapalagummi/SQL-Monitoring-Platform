import io
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

ROOT = Path(__file__).parent.parent
CSV = ROOT / "data_generation" / "output" / "fact_transactions.csv"
N_ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
CHUNK = 500_000
OUT = ROOT / "monitoring" / "reports" / ("copy_vs_insert_benchmark.json" if N_ROWS == 100_000 else f"copy_vs_insert_benchmark_{N_ROWS}.json")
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


def timed(conn, fn):
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bench")
        conn.commit()
        seconds = 0.0
        for df in pd.read_csv(CSV, nrows=N_ROWS, usecols=COLS, chunksize=CHUNK):
            df = df[COLS]
            start = time.perf_counter()
            fn(cur, df)
            conn.commit()
            seconds += time.perf_counter() - start
        cur.execute("SELECT COUNT(*) FROM bench")
        loaded = cur.fetchone()[0]
    print(f"{fn.__name__}: {loaded:,} rows in {seconds:.1f}s", flush=True)
    return {"seconds": round(seconds, 2), "rows_loaded": loaded, "rows_per_second": round(loaded / seconds)}


def run():
    conn = psycopg2.connect(**DB)
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS bench")
        cur.execute("CREATE TABLE bench (LIKE fact_transactions INCLUDING DEFAULTS)")
    conn.commit()

    results = {
        "copy": timed(conn, load_copy),
        "insert_executemany": timed(conn, load_executemany),
        "insert_execute_values_batched": timed(conn, load_execute_values),
    }
    with conn.cursor() as cur:
        cur.execute("DROP TABLE bench")
    conn.commit()
    conn.close()

    c = results["copy"]["seconds"]
    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "rows": results["copy"]["rows_loaded"],
        "chunk_size": CHUNK,
        "timing": "load time only, excluding CSV read; summed over chunks",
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
