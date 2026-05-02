"""
Synthetic Data Generator — Payments Transaction System
Generates 10M+ realistic financial payment records
Mac + VS Code compatible
"""

import pandas as pd
import numpy as np
import random
import os
import time
import json
from datetime import datetime, timedelta
from pathlib import Path

# ── CONFIG ────────────────────────────────────────────────────
SEED             = 42
np.random.seed(SEED)
random.seed(SEED)

N_ACCOUNTS       = 50_000
N_MERCHANTS      = 5_000
N_TRANSACTIONS   = 10_500_000
BATCH_SIZE       = 500_000
OUTPUT_DIR       = Path(__file__).parent.parent / "data_generation" / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# ── REFERENCE DATA ────────────────────────────────────────────
ACCOUNT_TYPES  = ["checking", "savings", "credit", "business"]
ACCOUNT_TYPE_W = [0.40, 0.25, 0.25, 0.10]
RISK_TIERS     = ["LOW", "MEDIUM", "HIGH"]
RISK_TIER_W    = [0.70, 0.20, 0.10]
COUNTRIES      = ["USA","UK","Canada","Germany","France","Australia","India","Singapore","UAE","Brazil"]
COUNTRY_W      = [0.45, 0.15, 0.10, 0.08, 0.07, 0.05, 0.04, 0.03, 0.02, 0.01]
REGIONS_MAP    = {
    "USA":"North America","Canada":"North America",
    "UK":"Europe","Germany":"Europe","France":"Europe",
    "Australia":"APAC","India":"APAC","Singapore":"APAC",
    "UAE":"Middle East","Brazil":"South America"
}
MERCHANT_CATS  = ["retail","food_beverage","travel","technology",
                  "healthcare","entertainment","financial_services",
                  "utilities","automotive","gambling"]
MERCHANT_CAT_W = [0.25, 0.20, 0.15, 0.12, 0.08, 0.07, 0.06, 0.04, 0.02, 0.01]
HIGH_RISK_CATS = {"gambling","financial_services"}
METHOD_IDS     = ["PMT001","PMT002","PMT003","PMT004","PMT005"]
METHOD_W       = [0.35, 0.35, 0.10, 0.15, 0.05]
TXN_TYPES      = ["purchase","refund","transfer","withdrawal"]
TXN_TYPE_W     = [0.70, 0.10, 0.12, 0.08]
TXN_STATUSES   = ["completed","pending","failed","reversed"]
TXN_STATUS_W   = [0.82, 0.08, 0.07, 0.03]
DEVICE_TYPES   = ["mobile","desktop","POS","ATM"]
DEVICE_TYPE_W  = [0.45, 0.30, 0.15, 0.10]
CURRENCIES     = ["USD","GBP","EUR","CAD","AUD"]
CURRENCY_W     = [0.60, 0.15, 0.12, 0.08, 0.05]
START_DATE     = datetime(2022, 1, 1)
END_DATE       = datetime(2024, 12, 31)
DATE_RANGE_S   = int((END_DATE - START_DATE).total_seconds())


def generate_accounts(n):
    print(f"  Generating {n:,} accounts...")
    account_types = np.random.choice(ACCOUNT_TYPES, n, p=ACCOUNT_TYPE_W)
    countries     = np.random.choice(COUNTRIES, n, p=COUNTRY_W)
    risk_tiers    = np.random.choice(RISK_TIERS, n, p=RISK_TIER_W)
    credit_limits = np.where(
        account_types == "credit",
        np.random.uniform(1000, 50000, n).round(2), np.nan
    )
    return pd.DataFrame({
        "account_id":     [f"ACC{str(i).zfill(8)}" for i in range(1, n+1)],
        "account_type":   account_types,
        "account_holder": [f"Account Holder {i}" for i in range(1, n+1)],
        "country":        countries,
        "region":         [REGIONS_MAP[c] for c in countries],
        "credit_limit":   credit_limits,
        "risk_tier":      risk_tiers,
        "is_active":      np.random.choice([True, False], n, p=[0.95, 0.05])
    })


def generate_merchants(n):
    print(f"  Generating {n:,} merchants...")
    categories = np.random.choice(MERCHANT_CATS, n, p=MERCHANT_CAT_W)
    countries  = np.random.choice(COUNTRIES, n, p=COUNTRY_W)
    return pd.DataFrame({
        "merchant_id":       [f"MER{str(i).zfill(6)}" for i in range(1, n+1)],
        "merchant_name":     [f"Merchant {i}" for i in range(1, n+1)],
        "merchant_category": categories,
        "country":           countries,
        "is_high_risk":      [c in HIGH_RISK_CATS for c in categories]
    })


def generate_batch(batch_num, size, account_ids, account_countries,
                   merchant_ids, method_ids):
    amounts      = np.random.lognormal(mean=4.5, sigma=1.8, size=size).round(2)
    amounts      = np.clip(amounts, 0.50, 500_000)
    offsets      = np.random.randint(0, DATE_RANGE_S, size)
    initiated_at = [START_DATE + timedelta(seconds=int(o)) for o in offsets]
    statuses     = np.random.choice(TXN_STATUSES, size, p=TXN_STATUS_W)
    settled_at   = [
        (initiated_at[i] + timedelta(hours=random.uniform(0.5, 72)))
        if statuses[i] == "completed" else None
        for i in range(size)
    ]
    acct_ids       = np.random.choice(account_ids, size)
    acct_countries = np.array([account_countries[a] for a in acct_ids])
    geo_mismatch   = np.random.random(size) < 0.05
    ip_countries   = np.where(
        geo_mismatch,
        np.random.choice(COUNTRIES, size),
        acct_countries
    )
    processing_ms  = np.random.randint(50, 5000, size)

    return pd.DataFrame({
        "account_id":       acct_ids,
        "merchant_id":      np.random.choice(merchant_ids, size),
        "method_id":        np.random.choice(method_ids, size, p=METHOD_W),
        "amount":           amounts,
        "currency":         np.random.choice(CURRENCIES, size, p=CURRENCY_W),
        "transaction_type": np.random.choice(TXN_TYPES, size, p=TXN_TYPE_W),
        "status":           statuses,
        "initiated_at":     initiated_at,
        "settled_at":       settled_at,
        "ip_country":       ip_countries,
        "device_type":      np.random.choice(DEVICE_TYPES, size, p=DEVICE_TYPE_W),
        "processing_ms":    processing_ms,
    })


def main():
    print("=" * 60)
    print("PAYMENTS SYNTHETIC DATA GENERATOR")
    print(f"Target: {N_TRANSACTIONS:,} transaction records")
    print("=" * 60)
    t0 = time.time()

    # Dimensions
    print("\n[1/4] Generating dimensions...")
    df_accounts  = generate_accounts(N_ACCOUNTS)
    df_merchants = generate_merchants(N_MERCHANTS)

    df_accounts.to_csv(OUTPUT_DIR / "dim_accounts.csv", index=False)
    df_merchants.to_csv(OUTPUT_DIR / "dim_merchants.csv", index=False)
    print(f"  Saved to {OUTPUT_DIR}")

    # Lookups
    account_ids      = df_accounts["account_id"].values
    account_countries = dict(zip(df_accounts["account_id"], df_accounts["country"]))
    merchant_ids     = df_merchants["merchant_id"].values

    # Transactions in batches
    print(f"\n[2/4] Generating {N_TRANSACTIONS:,} transactions...")
    txn_file    = OUTPUT_DIR / "fact_transactions.csv"
    first_batch = True
    total       = 0
    n_batches   = (N_TRANSACTIONS + BATCH_SIZE - 1) // BATCH_SIZE

    for batch_num in range(n_batches):
        current_size = min(BATCH_SIZE, N_TRANSACTIONS - total)
        if current_size <= 0:
            break
        bt = time.time()
        print(f"  Batch {batch_num+1}/{n_batches} — {current_size:,} records...", end=" ")

        df_batch = generate_batch(
            batch_num, current_size,
            account_ids, account_countries,
            merchant_ids, METHOD_IDS
        )
        df_batch.to_csv(
            txn_file,
            mode="w" if first_batch else "a",
            header=first_batch, index=False
        )
        first_batch = False
        total      += current_size
        print(f"done in {time.time()-bt:.1f}s | Total: {total:,}")

    # Data quality report
    print("\n[3/4] Generating data quality report...")
    df_sample = pd.read_csv(txn_file, nrows=100_000)
    report = {
        "generated_at":      datetime.now().isoformat(),
        "total_records":     total,
        "status_dist":       df_sample["status"].value_counts().to_dict(),
        "txn_type_dist":     df_sample["transaction_type"].value_counts().to_dict(),
        "currency_dist":     df_sample["currency"].value_counts().to_dict(),
        "avg_amount":        round(float(df_sample["amount"].mean()), 2),
        "median_amount":     round(float(df_sample["amount"].median()), 2),
        "max_amount":        round(float(df_sample["amount"].max()), 2),
        "avg_processing_ms": round(float(df_sample["processing_ms"].mean()), 2),
        "geo_mismatch_pct":  round(
            100.0 * (df_sample["ip_country"] !=
                     df_sample["account_id"].map(account_countries)).mean(), 2
        ),
        "high_amount_pct":   round(100.0 * (df_sample["amount"] > 10000).mean(), 2),
    }
    with open(OUTPUT_DIR / "data_quality_report.json", "w") as f:
        json.dump(report, f, indent=2)

    elapsed = time.time() - t0
    print(f"\n{'='*60}")
    print(f"GENERATION COMPLETE")
    print(f"  Total records:  {total:,}")
    print(f"  Time elapsed:   {elapsed:.1f}s")
    print(f"  Output:         {OUTPUT_DIR}")
    print(f"{'='*60}")

    # Print report summary
    print("\nData Quality Summary:")
    for k, v in report.items():
        if k not in ["status_dist", "txn_type_dist", "currency_dist"]:
            print(f"  {k}: {v}")


if __name__ == "__main__":
    main()
