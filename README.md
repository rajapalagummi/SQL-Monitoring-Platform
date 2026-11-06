# Payments Transaction Monitoring System

A production-grade financial data engineering project implementing ACID-compliant transaction monitoring, automated anomaly detection, real-time pipeline observability, and governance frameworks across 10M+ synthetic payment records.

---

## Architecture

```
sql_monitoring_v2/
├── data_generation/
│   ├── generate_data.py        # 10M+ synthetic record generator
│   └── output/                 # Generated CSVs (gitignored)
├── sql/
│   └── init/
│       └── 01_schema.sql       # Full schema: tables, triggers, procedures, views
├── etl/
│   └── etl_pipeline.py         # Validated batch ETL with audit, SLA, schema drift
├── monitoring/
│   ├── monitor.py              # 7 scenario monitoring + governance
│   ├── logs/                   # Pipeline and scenario logs
│   └── reports/                # CSV and JSON reports (Snowflake/Power BI ready)
├── docker/
│   └── docker-compose.yml      # PostgreSQL 15 + pgAdmin
├── run.py                      # Master orchestration script
├── requirements.txt
└── README.md
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Database | PostgreSQL 15 (ACID, serializable isolation) |
| Containerization | Docker + docker-compose |
| Data Generation | Python, NumPy, Pandas |
| ETL Pipeline | Python, psycopg2, PostgreSQL COPY |
| Monitoring | Python, SQL, JSON structured logging |
| Reporting | CSV exports (Snowflake, Power BI, Tableau ready) |
| Governance | Data lineage, quality rules, remediation workflows |

---

## Setup — Mac + VS Code

### 1. Prerequisites
- Docker Desktop for Mac
- Python 3.10+
- VS Code

### 2. Clone and setup
```bash
git clone https://github.com/YOUR_USERNAME/sql-monitoring-project.git
cd sql_monitoring_v2
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Run full pipeline
```bash
python run.py --all
```

### 4. Individual steps
```bash
python run.py --generate    # Generate 10.5M records (~10-15 min)
python run.py --etl         # Start Docker + load data (~30-45 min)
python run.py --monitor     # Run all monitoring scenarios
python run.py --down        # Stop Docker
```

---

## pgAdmin Access

After `docker compose up -d`:
- URL: http://localhost:5050
- Email: admin@payments.com
- Password: admin_pass
- Server: host=postgres, port=5432, db=payments_db, user=payments_user, pass=payments_pass

---

## Database Schema

### Dimension Tables
- `dim_accounts` — 50,000 account records
- `dim_merchants` — 5,000 merchant records
- `dim_payment_methods` — 5 payment methods

### Fact Table
- `fact_transactions` — 10.5M+ transaction records

### Audit Tables
- `audit_transaction_log` — Every status change
- `audit_anomaly_log` — All detected anomalies with severity
- `audit_pipeline_log` — ETL run history with SLA tracking
- `audit_schema_drift_log` — Schema deviation detection

### Governance Tables
- `governance_data_lineage` — Full data lineage documentation
- `governance_quality_rules` — Data quality rule definitions
- `governance_remediation_log` — Issue remediation workflows

### KPI Tables
- `kpi_daily_snapshots` — Daily aggregated KPIs
- `kpi_sla_tracking` — SLA performance by pipeline

---

## Automated Triggers (7 Scenarios)

| # | Trigger | Condition | Severity |
|---|---|---|---|
| 1 | Large Transaction | Amount > $10,000 | MEDIUM → CRITICAL |
| 2 | Failed Transaction | Status = failed | LOW |
| 3 | Status Change Audit | Any status update | INFO |
| 4 | Geo Mismatch | IP country ≠ account country | HIGH |
| 5 | High Risk Merchant | Merchant flagged | MEDIUM |
| 6 | Amount Validation | Amount ≤ 0 (non-refund) | EXCEPTION |
| 7 | SLA Breach | Pending > 24 hours | HIGH |

---

## Monitoring Scenarios

| Scenario | Description | Output |
|---|---|---|
| Volume & Velocity | 3x+ spike vs 7-day rolling avg | s1_volume_velocity.csv |
| Failed Transactions | Failed rate > 5% | s2_failed_transactions.csv |
| Geo Mismatch | Cross-border anomalies | s3_geo_mismatch.csv |
| High Risk Merchants | Gambling/financial activity | s4_high_risk_merchants.csv |
| Large Transactions | Unresolved large alerts | s5_large_transactions.csv |
| Account Anomalies | Accounts with >5 anomalies | s6_account_anomalies.csv |
| SLA Breaches | Pipeline SLA violations | s7_sla_breaches.csv |
| Pipeline Health | ETL success rate | pipeline_health.csv |
| Schema Drift | Column/type deviations | schema_drift.csv |
| Open Remediations | Outstanding governance issues | open_remediations.csv |

---

## Key Metrics

- **10.5M+ records** with ACID compliance and serializable isolation
- **24.9x faster** loads with PostgreSQL COPY vs row-by-row INSERT (3.5x vs batched INSERT) on 10,500,000 rows, measured in monitoring/reports/copy_vs_insert_benchmark_10500000.json
- **100% rollback-safe** via stored procedures
- **7 scenario types** monitored in real-time
- **SLA tracking** per pipeline run with breach detection
- **Full data lineage** documented from source to consumption
- **Snowflake-compatible** CSV exports for cloud data warehouse ingestion

---

## Connecting to Power BI / Tableau / Snowflake

Reports exported to `monitoring/reports/` as CSVs.

**Power BI:** Get Data → Text/CSV → select any report CSV

**Tableau:** Connect → Text File → select any report CSV

**Snowflake:**
```sql
COPY INTO payments_db.transaction_summary
FROM @my_stage/transaction_summary.csv
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"');
```

**Live PostgreSQL connection:**
- Host: localhost | Port: 5432
- Database: payments_db
- Username: payments_user | Password: payments_pass

---

## Stop
```bash
python run.py --down
```
