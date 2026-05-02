"""
Real-Time Monitoring System — Payments Transaction Platform
7 Scenario Types:
1. Transaction Volume & Velocity Anomalies
2. Failed Transaction Spikes
3. Geo-Mismatch Detection
4. High-Risk Merchant Activity
5. Large Transaction Alerts
6. Account Behavioral Anomalies
7. SLA Breach Monitoring
+ Pipeline Health
+ Governance Remediation Workflow
+ Schema Drift Reporting
"""

import os
import json
import time
import logging
import psycopg2
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text

# ── LOGGING ───────────────────────────────────────────────────
LOG_DIR    = Path(__file__).parent.parent / "monitoring" / "logs"
REPORT_DIR = Path(__file__).parent.parent / "monitoring" / "reports"
LOG_DIR.mkdir(parents=True, exist_ok=True)
REPORT_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(
            LOG_DIR / f"monitoring_{datetime.now().strftime('%Y%m%d')}.log"
        ),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

DB_CONFIG = {
    "host":     os.getenv("DB_HOST", "localhost"),
    "port":     int(os.getenv("DB_PORT", 5432)),
    "database": os.getenv("DB_NAME", "payments_db"),
    "user":     os.getenv("DB_USER", "payments_user"),
    "password": os.getenv("DB_PASS", "payments_pass"),
}

THRESHOLDS = {
    "failed_rate_pct":          5.0,
    "large_txn_amount":         10000,
    "velocity_spike_multiplier": 3.0,
    "geo_mismatch_pct":         3.0,
    "high_risk_pct":            2.0,
    "account_anomaly_threshold": 5,
    "sla_breach_pct":           2.0,
}


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


def get_engine():
    db = DB_CONFIG
    url = (
        f"postgresql+psycopg2://{db['user']}:{db['password']}"
        f"@{db['host']}:{db['port']}/{db['database']}"
    )
    return create_engine(url)


def run_query(query, params=None):
    engine = get_engine()
    with engine.connect() as conn:
        if params:
            return pd.read_sql(text(query), conn, params=params)
        return pd.read_sql(text(query), conn)


def log_result(scenario, status, details):
    entry = {
        "timestamp": datetime.now().isoformat(),
        "scenario":  scenario,
        "status":    status,
        "details":   details
    }
    log_file = REPORT_DIR / f"scenario_log_{datetime.now().strftime('%Y%m%d')}.jsonl"
    with open(log_file, "a") as f:
        f.write(json.dumps(entry) + "\n")
    symbol = "✅" if status == "OK" else "🚨" if status == "ALERT" else "⚠️"
    logger.info(f"{symbol} [{scenario}] {status} — {details}")


# ── SCENARIO 1: VOLUME & VELOCITY ─────────────────────────────
def scenario_volume_velocity():
    query = """
        WITH daily AS (
            SELECT DATE(initiated_at) AS txn_date, COUNT(*) AS daily_count
            FROM fact_transactions GROUP BY DATE(initiated_at)
        ),
        rolling AS (
            SELECT txn_date, daily_count,
                   AVG(daily_count) OVER (
                       ORDER BY txn_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
                   ) AS rolling_avg_7d
            FROM daily
        )
        SELECT *, ROUND(daily_count::numeric / NULLIF(rolling_avg_7d,0), 2) AS spike_ratio
        FROM rolling ORDER BY txn_date DESC LIMIT 30;
    """
    df = run_query(query)
    spikes = df[df["spike_ratio"] > THRESHOLDS["velocity_spike_multiplier"]]
    status = "ALERT" if len(spikes) > 0 else "OK"
    log_result("VOLUME_VELOCITY", status, {
        "spike_days":  int(len(spikes)),
        "max_ratio":   float(spikes["spike_ratio"].max()) if len(spikes) > 0 else 0,
        "threshold":   THRESHOLDS["velocity_spike_multiplier"]
    })
    df.to_csv(REPORT_DIR / "s1_volume_velocity.csv", index=False)
    return df


# ── SCENARIO 2: FAILED TRANSACTIONS ───────────────────────────
def scenario_failed_transactions():
    query = """
        SELECT DATE(initiated_at) AS txn_date, COUNT(*) AS total,
               COUNT(*) FILTER (WHERE status='failed') AS failed_count,
               ROUND(100.0 * COUNT(*) FILTER (WHERE status='failed')
                     / NULLIF(COUNT(*),0), 2) AS failed_rate_pct
        FROM fact_transactions
        GROUP BY DATE(initiated_at) ORDER BY txn_date DESC LIMIT 30;
    """
    df     = run_query(query)
    alerts = df[df["failed_rate_pct"] > THRESHOLDS["failed_rate_pct"]]
    status = "ALERT" if len(alerts) > 0 else "OK"
    log_result("FAILED_TRANSACTIONS", status, {
        "alert_days":    int(len(alerts)),
        "max_fail_rate": float(alerts["failed_rate_pct"].max()) if len(alerts) > 0 else 0,
        "threshold_pct": THRESHOLDS["failed_rate_pct"]
    })
    df.to_csv(REPORT_DIR / "s2_failed_transactions.csv", index=False)
    return df


# ── SCENARIO 3: GEO MISMATCH ──────────────────────────────────
def scenario_geo_mismatch():
    query = """
        SELECT DATE(t.initiated_at) AS txn_date, COUNT(*) AS total,
               COUNT(*) FILTER (WHERE al.anomaly_type='GEO_MISMATCH') AS geo_count,
               ROUND(100.0 * COUNT(*) FILTER (WHERE al.anomaly_type='GEO_MISMATCH')
                     / NULLIF(COUNT(*),0), 2) AS mismatch_rate_pct
        FROM fact_transactions t
        LEFT JOIN audit_anomaly_log al ON t.transaction_id = al.transaction_id
        GROUP BY DATE(t.initiated_at) ORDER BY txn_date DESC LIMIT 30;
    """
    df     = run_query(query)
    alerts = df[df["mismatch_rate_pct"] > THRESHOLDS["geo_mismatch_pct"]]
    status = "ALERT" if len(alerts) > 0 else "OK"
    log_result("GEO_MISMATCH", status, {
        "alert_days":       int(len(alerts)),
        "max_mismatch_pct": float(alerts["mismatch_rate_pct"].max()) if len(alerts) > 0 else 0,
    })
    df.to_csv(REPORT_DIR / "s3_geo_mismatch.csv", index=False)
    return df


# ── SCENARIO 4: HIGH RISK MERCHANTS ───────────────────────────
def scenario_high_risk_merchants():
    query = """
        SELECT m.merchant_category, m.merchant_id,
               COUNT(t.transaction_id) AS txn_count,
               SUM(t.amount) AS total_volume,
               AVG(t.amount) AS avg_amount
        FROM fact_transactions t
        JOIN dim_merchants m ON t.merchant_id = m.merchant_id
        WHERE m.is_high_risk = TRUE
        GROUP BY m.merchant_category, m.merchant_id
        ORDER BY txn_count DESC LIMIT 50;
    """
    df = run_query(query)
    log_result("HIGH_RISK_MERCHANTS", "ALERT" if len(df) > 0 else "OK", {
        "high_risk_merchants_active": int(len(df)),
        "total_volume":               float(df["total_volume"].sum()) if len(df) > 0 else 0,
    })
    df.to_csv(REPORT_DIR / "s4_high_risk_merchants.csv", index=False)
    return df


# ── SCENARIO 5: LARGE TRANSACTIONS ────────────────────────────
def scenario_large_transactions():
    query = """
        SELECT t.transaction_id, t.account_id, t.amount,
               t.currency, t.status, t.initiated_at,
               al.severity, al.anomaly_type, al.is_resolved
        FROM fact_transactions t
        JOIN audit_anomaly_log al ON t.transaction_id = al.transaction_id
        WHERE al.anomaly_type = 'LARGE_TRANSACTION'
          AND al.is_resolved = FALSE
        ORDER BY t.amount DESC LIMIT 100;
    """
    df       = run_query(query)
    critical = df[df["severity"] == "CRITICAL"] if len(df) > 0 else pd.DataFrame()
    status   = "ALERT" if len(critical) > 0 else "WARNING" if len(df) > 0 else "OK"
    log_result("LARGE_TRANSACTIONS", status, {
        "total":          int(len(df)),
        "critical_count": int(len(critical)),
        "max_amount":     float(df["amount"].max()) if len(df) > 0 else 0,
    })
    df.to_csv(REPORT_DIR / "s5_large_transactions.csv", index=False)
    return df


# ── SCENARIO 6: ACCOUNT BEHAVIORAL ANOMALIES ──────────────────
def scenario_account_anomalies():
    query = """
        SELECT account_id, COUNT(*) AS total_anomalies,
               COUNT(DISTINCT anomaly_type) AS unique_types,
               MAX(severity) AS max_severity,
               MIN(detected_at) AS first_detected,
               MAX(detected_at) AS last_detected
        FROM audit_anomaly_log
        WHERE is_resolved = FALSE
        GROUP BY account_id
        HAVING COUNT(*) > %s
        ORDER BY total_anomalies DESC LIMIT 50;
    """
    threshold = THRESHOLDS["account_anomaly_threshold"]
    query_with_val = query.replace("%s", str(threshold))
    df = run_query(query_with_val)
    log_result("ACCOUNT_ANOMALIES", "ALERT" if len(df) > 0 else "OK", {
        "high_risk_accounts": int(len(df)),
        "max_anomalies":      int(df["total_anomalies"].max()) if len(df) > 0 else 0,
    })
    df.to_csv(REPORT_DIR / "s6_account_anomalies.csv", index=False)
    return df


# ── SCENARIO 7: SLA BREACH MONITORING ────────────────────────
def scenario_sla_breaches():
    query = """
        SELECT DATE(initiated_at) AS txn_date,
               COUNT(*) AS total,
               COUNT(*) FILTER (WHERE sla_breached=TRUE) AS breached_count,
               ROUND(100.0 * COUNT(*) FILTER (WHERE sla_breached=TRUE)
                     / NULLIF(COUNT(*),0), 2) AS breach_rate_pct,
               AVG(processing_ms) AS avg_processing_ms
        FROM fact_transactions
        GROUP BY DATE(initiated_at)
        ORDER BY txn_date DESC LIMIT 30;
    """
    df     = run_query(query)
    alerts = df[df["breach_rate_pct"] > THRESHOLDS["sla_breach_pct"]]
    status = "ALERT" if len(alerts) > 0 else "OK"
    log_result("SLA_BREACHES", status, {
        "alert_days":    int(len(alerts)),
        "max_breach_pct": float(alerts["breach_rate_pct"].max()) if len(alerts) > 0 else 0,
        "threshold_pct": THRESHOLDS["sla_breach_pct"]
    })
    df.to_csv(REPORT_DIR / "s7_sla_breaches.csv", index=False)
    return df


# ── PIPELINE HEALTH ───────────────────────────────────────────
def scenario_pipeline_health():
    query = "SELECT * FROM vw_pipeline_health;"
    df = run_query(query)
    failed = df[df["failed"] > 0] if len(df) > 0 else pd.DataFrame()
    log_result("PIPELINE_HEALTH", "ALERT" if len(failed) > 0 else "OK", {
        "total_pipelines":  int(len(df)),
        "failed_pipelines": int(len(failed)),
        "total_records":    int(df["total_records"].sum()) if len(df) > 0 else 0,
        "sla_violations":   int(df["total_schema_violations"].sum()) if len(df) > 0 else 0,
    })
    df.to_csv(REPORT_DIR / "pipeline_health.csv", index=False)
    return df


# ── GOVERNANCE: SCHEMA DRIFT ──────────────────────────────────
def scenario_schema_drift():
    query = """
        SELECT table_name, column_name, drift_type,
               COUNT(*) AS occurrence_count,
               MAX(detected_at) AS last_detected,
               COUNT(*) FILTER (WHERE NOT is_resolved) AS unresolved_count
        FROM audit_schema_drift_log
        GROUP BY table_name, column_name, drift_type
        ORDER BY last_detected DESC;
    """
    df = run_query(query)
    log_result("SCHEMA_DRIFT", "ALERT" if len(df) > 0 else "OK", {
        "total_drift_events": int(len(df)),
        "unresolved":         int(df["unresolved_count"].sum()) if len(df) > 0 else 0,
    })
    df.to_csv(REPORT_DIR / "schema_drift.csv", index=False)
    return df


# ── GOVERNANCE: OPEN REMEDIATIONS ─────────────────────────────
def scenario_open_remediations():
    query = """
        SELECT rl.remediation_id, rl.issue_type, rl.root_cause,
               rl.remediation_action, rl.status, rl.opened_at,
               al.anomaly_type, al.severity
        FROM governance_remediation_log rl
        LEFT JOIN audit_anomaly_log al ON rl.anomaly_id = al.anomaly_id
        WHERE rl.status = 'OPEN'
        ORDER BY rl.opened_at DESC;
    """
    df = run_query(query)
    log_result("OPEN_REMEDIATIONS", "ALERT" if len(df) > 0 else "OK", {
        "open_items": int(len(df)),
    })
    df.to_csv(REPORT_DIR / "open_remediations.csv", index=False)
    return df


# ── DAILY KPI SUMMARY ─────────────────────────────────────────
def generate_daily_summary():
    query = """
        SELECT * FROM kpi_daily_snapshots
        ORDER BY snapshot_date DESC LIMIT 30;
    """
    df = run_query(query)
    df.to_csv(REPORT_DIR / "kpi_daily_summary.csv", index=False)

    summary = {
        "generated_at":      datetime.now().isoformat(),
        "days_covered":      int(len(df)),
        "avg_success_rate":  float(df["success_rate_pct"].mean().round(2)) if len(df) > 0 else 0,
        "total_transactions": int(df["total_transactions"].sum()) if len(df) > 0 else 0,
        "total_volume":      float(df["total_volume"].sum()) if len(df) > 0 else 0,
        "total_anomalies":   int(df["anomaly_count"].sum()) if len(df) > 0 else 0,
        "total_sla_breaches": int(df["sla_breach_count"].sum()) if len(df) > 0 else 0,
    }
    with open(REPORT_DIR / "daily_summary.json", "w") as f:
        json.dump(summary, f, indent=2)

    logger.info(f"📊 Daily summary: {REPORT_DIR / 'daily_summary.json'}")
    return df


# ── MAIN ──────────────────────────────────────────────────────
def run_all_scenarios():
    logger.info("=" * 60)
    logger.info(f"MONITORING RUN — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    scenarios = [
        ("Scenario 1: Volume & Velocity",      scenario_volume_velocity),
        ("Scenario 2: Failed Transactions",     scenario_failed_transactions),
        ("Scenario 3: Geo Mismatch",            scenario_geo_mismatch),
        ("Scenario 4: High Risk Merchants",     scenario_high_risk_merchants),
        ("Scenario 5: Large Transactions",      scenario_large_transactions),
        ("Scenario 6: Account Anomalies",       scenario_account_anomalies),
        ("Scenario 7: SLA Breaches",            scenario_sla_breaches),
        ("Pipeline Health",                     scenario_pipeline_health),
        ("Schema Drift",                        scenario_schema_drift),
        ("Open Remediations",                   scenario_open_remediations),
    ]

    results = {}
    for name, fn in scenarios:
        logger.info(f"\nRunning: {name}")
        try:
            result = fn()
            results[name] = {"status": "completed", "rows": len(result)}
        except Exception as e:
            logger.error(f"  ❌ {name} failed: {e}")
            results[name] = {"status": "error", "error": str(e)}

    generate_daily_summary()

    logger.info(f"\n{'='*60}")
    logger.info("MONITORING RUN COMPLETE")
    for name, r in results.items():
        icon = "✅" if r["status"] == "completed" else "❌"
        logger.info(f"  {icon} {name}")
    logger.info(f"Reports: {REPORT_DIR}")
    logger.info(f"{'='*60}")
    return results


if __name__ == "__main__":
    run_all_scenarios()
