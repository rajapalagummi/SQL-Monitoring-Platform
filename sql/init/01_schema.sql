-- ============================================================
-- PAYMENTS TRANSACTION MONITORING SYSTEM
-- Full Schema: Dimensions + Facts + Audit + Governance + KPI
-- ============================================================

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ── DIMENSION: ACCOUNTS ──────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_accounts (
    account_id          VARCHAR(20) PRIMARY KEY,
    account_type        VARCHAR(30) NOT NULL,
    account_holder      VARCHAR(100) NOT NULL,
    country             VARCHAR(50) NOT NULL,
    region              VARCHAR(50) NOT NULL,
    credit_limit        NUMERIC(12,2),
    risk_tier           VARCHAR(10) NOT NULL,
    created_at          TIMESTAMP DEFAULT NOW(),
    is_active           BOOLEAN DEFAULT TRUE
);

-- ── DIMENSION: MERCHANTS ─────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_merchants (
    merchant_id         VARCHAR(20) PRIMARY KEY,
    merchant_name       VARCHAR(100) NOT NULL,
    merchant_category   VARCHAR(50) NOT NULL,
    country             VARCHAR(50) NOT NULL,
    is_high_risk        BOOLEAN DEFAULT FALSE,
    created_at          TIMESTAMP DEFAULT NOW()
);

-- ── DIMENSION: PAYMENT METHODS ───────────────────────────────
CREATE TABLE IF NOT EXISTS dim_payment_methods (
    method_id           VARCHAR(10) PRIMARY KEY,
    method_name         VARCHAR(30) NOT NULL,
    processing_fee_pct  NUMERIC(5,4) NOT NULL,
    max_limit           NUMERIC(12,2) NOT NULL
);

-- ── FACT: TRANSACTIONS ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    account_id          VARCHAR(20) NOT NULL REFERENCES dim_accounts(account_id),
    merchant_id         VARCHAR(20) NOT NULL REFERENCES dim_merchants(merchant_id),
    method_id           VARCHAR(10) NOT NULL REFERENCES dim_payment_methods(method_id),
    amount              NUMERIC(12,2) NOT NULL,
    currency            VARCHAR(3) NOT NULL DEFAULT 'USD',
    transaction_type    VARCHAR(20) NOT NULL,
    status              VARCHAR(20) NOT NULL,
    initiated_at        TIMESTAMP NOT NULL,
    settled_at          TIMESTAMP,
    ip_country          VARCHAR(50),
    device_type         VARCHAR(20),
    is_flagged          BOOLEAN DEFAULT FALSE,
    flag_reason         VARCHAR(200),
    sla_breached        BOOLEAN DEFAULT FALSE,
    processing_ms       INTEGER,
    created_at          TIMESTAMP DEFAULT NOW()
);

-- ── AUDIT: TRANSACTION LOG ───────────────────────────────────
CREATE TABLE IF NOT EXISTS audit_transaction_log (
    log_id              SERIAL PRIMARY KEY,
    transaction_id      UUID,
    event_type          VARCHAR(50) NOT NULL,
    event_description   TEXT,
    old_status          VARCHAR(20),
    new_status          VARCHAR(20),
    triggered_by        VARCHAR(50) DEFAULT 'SYSTEM',
    logged_at           TIMESTAMP DEFAULT NOW()
);

-- ── AUDIT: ANOMALY LOG ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS audit_anomaly_log (
    anomaly_id          SERIAL PRIMARY KEY,
    transaction_id      UUID,
    account_id          VARCHAR(20),
    anomaly_type        VARCHAR(100) NOT NULL,
    severity            VARCHAR(10) NOT NULL,
    details             TEXT,
    detected_at         TIMESTAMP DEFAULT NOW(),
    is_resolved         BOOLEAN DEFAULT FALSE,
    resolved_at         TIMESTAMP,
    remediation_notes   TEXT
);

-- ── AUDIT: PIPELINE LOG ──────────────────────────────────────
CREATE TABLE IF NOT EXISTS audit_pipeline_log (
    pipeline_id         SERIAL PRIMARY KEY,
    pipeline_name       VARCHAR(100) NOT NULL,
    batch_id            VARCHAR(50),
    records_processed   INTEGER DEFAULT 0,
    records_failed      INTEGER DEFAULT 0,
    records_validated   INTEGER DEFAULT 0,
    schema_violations   INTEGER DEFAULT 0,
    status              VARCHAR(20) NOT NULL,
    sla_target_seconds  INTEGER DEFAULT 3600,
    actual_seconds      INTEGER,
    sla_met             BOOLEAN,
    started_at          TIMESTAMP DEFAULT NOW(),
    completed_at        TIMESTAMP,
    error_message       TEXT
);

-- ── AUDIT: SCHEMA DRIFT LOG ──────────────────────────────────
CREATE TABLE IF NOT EXISTS audit_schema_drift_log (
    drift_id            SERIAL PRIMARY KEY,
    table_name          VARCHAR(100) NOT NULL,
    column_name         VARCHAR(100),
    drift_type          VARCHAR(50) NOT NULL,
    expected_value      TEXT,
    actual_value        TEXT,
    detected_at         TIMESTAMP DEFAULT NOW(),
    is_resolved         BOOLEAN DEFAULT FALSE
);

-- ── GOVERNANCE: DATA LINEAGE ─────────────────────────────────
CREATE TABLE IF NOT EXISTS governance_data_lineage (
    lineage_id          SERIAL PRIMARY KEY,
    source_system       VARCHAR(100) NOT NULL,
    source_table        VARCHAR(100),
    target_table        VARCHAR(100) NOT NULL,
    transformation_type VARCHAR(50) NOT NULL,
    column_mappings     TEXT,
    data_owner          VARCHAR(100),
    steward             VARCHAR(100),
    last_updated        TIMESTAMP DEFAULT NOW(),
    is_active           BOOLEAN DEFAULT TRUE
);

-- ── GOVERNANCE: DATA QUALITY RULES ──────────────────────────
CREATE TABLE IF NOT EXISTS governance_quality_rules (
    rule_id             SERIAL PRIMARY KEY,
    table_name          VARCHAR(100) NOT NULL,
    column_name         VARCHAR(100),
    rule_type           VARCHAR(50) NOT NULL,
    rule_definition     TEXT NOT NULL,
    severity            VARCHAR(10) NOT NULL,
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP DEFAULT NOW()
);

-- ── GOVERNANCE: REMEDIATION LOG ──────────────────────────────
CREATE TABLE IF NOT EXISTS governance_remediation_log (
    remediation_id      SERIAL PRIMARY KEY,
    anomaly_id          INTEGER REFERENCES audit_anomaly_log(anomaly_id),
    pipeline_id         INTEGER REFERENCES audit_pipeline_log(pipeline_id),
    issue_type          VARCHAR(100) NOT NULL,
    root_cause          TEXT,
    remediation_action  TEXT NOT NULL,
    assigned_to         VARCHAR(100) DEFAULT 'SYSTEM',
    status              VARCHAR(20) DEFAULT 'OPEN',
    opened_at           TIMESTAMP DEFAULT NOW(),
    resolved_at         TIMESTAMP,
    post_incident_notes TEXT
);

-- ── KPI: SNAPSHOTS ───────────────────────────────────────────
CREATE TABLE IF NOT EXISTS kpi_daily_snapshots (
    snapshot_id         SERIAL PRIMARY KEY,
    snapshot_date       DATE NOT NULL UNIQUE,
    total_transactions  INTEGER DEFAULT 0,
    total_volume        NUMERIC(15,2) DEFAULT 0,
    failed_count        INTEGER DEFAULT 0,
    flagged_count       INTEGER DEFAULT 0,
    anomaly_count       INTEGER DEFAULT 0,
    schema_drift_count  INTEGER DEFAULT 0,
    sla_breach_count    INTEGER DEFAULT 0,
    avg_amount          NUMERIC(10,2) DEFAULT 0,
    success_rate_pct    NUMERIC(5,2) DEFAULT 0,
    avg_processing_ms   NUMERIC(10,2) DEFAULT 0,
    created_at          TIMESTAMP DEFAULT NOW()
);

-- ── KPI: SLA TRACKING ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS kpi_sla_tracking (
    sla_id              SERIAL PRIMARY KEY,
    pipeline_name       VARCHAR(100) NOT NULL,
    sla_date            DATE NOT NULL,
    target_seconds      INTEGER NOT NULL,
    actual_seconds      INTEGER,
    records_target      INTEGER,
    records_actual      INTEGER,
    met_time_sla        BOOLEAN,
    met_volume_sla      BOOLEAN,
    notes               TEXT,
    created_at          TIMESTAMP DEFAULT NOW()
);

-- ============================================================
-- INDEXES
-- ============================================================
CREATE INDEX IF NOT EXISTS idx_txn_account    ON fact_transactions(account_id);
CREATE INDEX IF NOT EXISTS idx_txn_merchant   ON fact_transactions(merchant_id);
CREATE INDEX IF NOT EXISTS idx_txn_initiated  ON fact_transactions(initiated_at);
CREATE INDEX IF NOT EXISTS idx_txn_status     ON fact_transactions(status);
CREATE INDEX IF NOT EXISTS idx_txn_flagged    ON fact_transactions(is_flagged);
CREATE INDEX IF NOT EXISTS idx_anomaly_acct   ON audit_anomaly_log(account_id);
CREATE INDEX IF NOT EXISTS idx_anomaly_type   ON audit_anomaly_log(anomaly_type);
CREATE INDEX IF NOT EXISTS idx_pipeline_name  ON audit_pipeline_log(pipeline_name);
CREATE INDEX IF NOT EXISTS idx_kpi_date       ON kpi_daily_snapshots(snapshot_date);

-- ============================================================
-- TRIGGER 1: LARGE TRANSACTION DETECTION
-- ============================================================
CREATE OR REPLACE FUNCTION fn_detect_large_transaction()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.amount > 10000 THEN
        INSERT INTO audit_anomaly_log (
            transaction_id, account_id, anomaly_type, severity, details
        ) VALUES (
            NEW.transaction_id, NEW.account_id, 'LARGE_TRANSACTION',
            CASE WHEN NEW.amount > 50000 THEN 'CRITICAL'
                 WHEN NEW.amount > 25000 THEN 'HIGH'
                 ELSE 'MEDIUM' END,
            FORMAT('Amount $%s exceeds threshold for account %s via %s',
                   NEW.amount, NEW.account_id, NEW.method_id)
        );
        UPDATE fact_transactions
        SET is_flagged = TRUE,
            flag_reason = COALESCE(flag_reason || ' | ', '') || 'LARGE_TXN'
        WHERE transaction_id = NEW.transaction_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_large_transaction
AFTER INSERT ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_detect_large_transaction();

-- ============================================================
-- TRIGGER 2: FAILED TRANSACTION DETECTION
-- ============================================================
CREATE OR REPLACE FUNCTION fn_detect_failed_transaction()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status = 'failed' THEN
        INSERT INTO audit_anomaly_log (
            transaction_id, account_id, anomaly_type, severity, details
        ) VALUES (
            NEW.transaction_id, NEW.account_id, 'FAILED_TRANSACTION', 'LOW',
            FORMAT('Transaction %s failed for account %s at merchant %s',
                   NEW.transaction_id, NEW.account_id, NEW.merchant_id)
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_failed_transaction
AFTER INSERT ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_detect_failed_transaction();

-- ============================================================
-- TRIGGER 3: STATUS CHANGE AUDIT TRAIL
-- ============================================================
CREATE OR REPLACE FUNCTION fn_audit_status_change()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.status <> NEW.status THEN
        INSERT INTO audit_transaction_log (
            transaction_id, event_type, event_description,
            old_status, new_status
        ) VALUES (
            NEW.transaction_id, 'STATUS_CHANGE',
            FORMAT('Status changed from %s to %s', OLD.status, NEW.status),
            OLD.status, NEW.status
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_status_change
AFTER UPDATE ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_audit_status_change();

-- ============================================================
-- TRIGGER 4: GEO MISMATCH DETECTION
-- ============================================================
CREATE OR REPLACE FUNCTION fn_detect_geo_mismatch()
RETURNS TRIGGER AS $$
DECLARE v_account_country VARCHAR(50);
BEGIN
    SELECT country INTO v_account_country
    FROM dim_accounts WHERE account_id = NEW.account_id;
    IF NEW.ip_country IS NOT NULL AND NEW.ip_country <> v_account_country THEN
        INSERT INTO audit_anomaly_log (
            transaction_id, account_id, anomaly_type, severity, details
        ) VALUES (
            NEW.transaction_id, NEW.account_id, 'GEO_MISMATCH', 'HIGH',
            FORMAT('Account country %s but transaction from %s',
                   v_account_country, NEW.ip_country)
        );
        UPDATE fact_transactions
        SET is_flagged = TRUE,
            flag_reason = COALESCE(flag_reason || ' | ', '') || 'GEO_MISMATCH'
        WHERE transaction_id = NEW.transaction_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_geo_mismatch
AFTER INSERT ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_detect_geo_mismatch();

-- ============================================================
-- TRIGGER 5: HIGH RISK MERCHANT
-- ============================================================
CREATE OR REPLACE FUNCTION fn_detect_high_risk_merchant()
RETURNS TRIGGER AS $$
DECLARE v_is_high_risk BOOLEAN;
BEGIN
    SELECT is_high_risk INTO v_is_high_risk
    FROM dim_merchants WHERE merchant_id = NEW.merchant_id;
    IF v_is_high_risk THEN
        INSERT INTO audit_anomaly_log (
            transaction_id, account_id, anomaly_type, severity, details
        ) VALUES (
            NEW.transaction_id, NEW.account_id, 'HIGH_RISK_MERCHANT', 'MEDIUM',
            FORMAT('Transaction at high-risk merchant %s', NEW.merchant_id)
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_high_risk_merchant
AFTER INSERT ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_detect_high_risk_merchant();

-- ============================================================
-- TRIGGER 6: AMOUNT VALIDATION (BEFORE INSERT)
-- ============================================================
CREATE OR REPLACE FUNCTION fn_validate_amount()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.amount <= 0 AND NEW.transaction_type <> 'refund' THEN
        RAISE EXCEPTION 'Invalid amount: % for type %', NEW.amount, NEW.transaction_type;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_validate_amount
BEFORE INSERT ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_validate_amount();

-- ============================================================
-- TRIGGER 7: SLA BREACH DETECTION
-- ============================================================
CREATE OR REPLACE FUNCTION fn_detect_sla_breach()
RETURNS TRIGGER AS $$
BEGIN
    -- Flag transactions pending > 24 hours as SLA breach
    IF NEW.status = 'pending' AND
       EXTRACT(EPOCH FROM (NOW() - NEW.initiated_at)) > 86400 THEN
        UPDATE fact_transactions
        SET sla_breached = TRUE
        WHERE transaction_id = NEW.transaction_id;
        INSERT INTO audit_anomaly_log (
            transaction_id, account_id, anomaly_type, severity, details
        ) VALUES (
            NEW.transaction_id, NEW.account_id, 'SLA_BREACH', 'HIGH',
            FORMAT('Transaction pending > 24hrs. Initiated: %s', NEW.initiated_at)
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_sla_breach
AFTER INSERT ON fact_transactions
FOR EACH ROW EXECUTE FUNCTION fn_detect_sla_breach();

-- ============================================================
-- STORED PROCEDURES
-- ============================================================

-- Safe transaction insert with full rollback
CREATE OR REPLACE PROCEDURE sp_insert_transaction(
    p_account_id VARCHAR, p_merchant_id VARCHAR, p_method_id VARCHAR,
    p_amount NUMERIC, p_currency VARCHAR, p_transaction_type VARCHAR,
    p_status VARCHAR, p_initiated_at TIMESTAMP,
    p_ip_country VARCHAR, p_device_type VARCHAR, p_processing_ms INTEGER
)
LANGUAGE plpgsql AS $$
DECLARE v_transaction_id UUID;
BEGIN
    INSERT INTO fact_transactions (
        account_id, merchant_id, method_id, amount, currency,
        transaction_type, status, initiated_at, ip_country,
        device_type, processing_ms
    ) VALUES (
        p_account_id, p_merchant_id, p_method_id, p_amount, p_currency,
        p_transaction_type, p_status, p_initiated_at, p_ip_country,
        p_device_type, p_processing_ms
    ) RETURNING transaction_id INTO v_transaction_id;

    INSERT INTO audit_transaction_log (
        transaction_id, event_type, event_description, new_status
    ) VALUES (
        v_transaction_id, 'INSERT', 'Transaction recorded', p_status
    );
    COMMIT;
EXCEPTION WHEN OTHERS THEN
    ROLLBACK;
    INSERT INTO audit_pipeline_log (pipeline_name, status, error_message)
    VALUES ('sp_insert_transaction', 'FAILED', SQLERRM);
    RAISE;
END;
$$;

-- Daily KPI snapshot
CREATE OR REPLACE PROCEDURE sp_generate_kpi_snapshot(p_date DATE DEFAULT CURRENT_DATE)
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO kpi_daily_snapshots (
        snapshot_date, total_transactions, total_volume,
        failed_count, flagged_count, anomaly_count,
        sla_breach_count, avg_amount, success_rate_pct, avg_processing_ms
    )
    SELECT
        p_date,
        COUNT(*),
        COALESCE(SUM(amount), 0),
        COUNT(*) FILTER (WHERE status = 'failed'),
        COUNT(*) FILTER (WHERE is_flagged = TRUE),
        (SELECT COUNT(*) FROM audit_anomaly_log WHERE DATE(detected_at) = p_date),
        COUNT(*) FILTER (WHERE sla_breached = TRUE),
        COALESCE(AVG(amount), 0),
        ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'completed') / NULLIF(COUNT(*), 0), 2),
        COALESCE(AVG(processing_ms), 0)
    FROM fact_transactions
    WHERE DATE(initiated_at) = p_date
    ON CONFLICT (snapshot_date) DO UPDATE SET
        total_transactions = EXCLUDED.total_transactions,
        total_volume = EXCLUDED.total_volume,
        failed_count = EXCLUDED.failed_count,
        flagged_count = EXCLUDED.flagged_count,
        anomaly_count = EXCLUDED.anomaly_count,
        sla_breach_count = EXCLUDED.sla_breach_count,
        avg_amount = EXCLUDED.avg_amount,
        success_rate_pct = EXCLUDED.success_rate_pct,
        avg_processing_ms = EXCLUDED.avg_processing_ms;
    COMMIT;
END;
$$;

-- Remediation workflow
CREATE OR REPLACE PROCEDURE sp_open_remediation(
    p_anomaly_id INTEGER, p_root_cause TEXT, p_action TEXT
)
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO governance_remediation_log (
        anomaly_id, issue_type, root_cause, remediation_action, status
    )
    SELECT p_anomaly_id, anomaly_type, p_root_cause, p_action, 'OPEN'
    FROM audit_anomaly_log WHERE anomaly_id = p_anomaly_id;
    COMMIT;
END;
$$;

-- ============================================================
-- REPORTING VIEWS
-- ============================================================

CREATE OR REPLACE VIEW vw_transaction_summary AS
SELECT
    DATE(initiated_at)      AS txn_date,
    status,
    transaction_type,
    currency,
    COUNT(*)                AS txn_count,
    SUM(amount)             AS total_volume,
    AVG(amount)             AS avg_amount,
    COUNT(*) FILTER (WHERE is_flagged)  AS flagged_count,
    COUNT(*) FILTER (WHERE sla_breached) AS sla_breach_count,
    AVG(processing_ms)      AS avg_processing_ms
FROM fact_transactions
GROUP BY DATE(initiated_at), status, transaction_type, currency;

CREATE OR REPLACE VIEW vw_account_risk_profile AS
SELECT
    a.account_id, a.account_type, a.risk_tier, a.country,
    COUNT(t.transaction_id)     AS total_transactions,
    COALESCE(SUM(t.amount), 0)  AS total_volume,
    COUNT(al.anomaly_id)        AS anomaly_count,
    MAX(al.severity)            AS max_severity,
    COUNT(*) FILTER (WHERE t.is_flagged) AS flagged_count
FROM dim_accounts a
LEFT JOIN fact_transactions t  ON a.account_id = t.account_id
LEFT JOIN audit_anomaly_log al ON a.account_id = al.account_id
GROUP BY a.account_id, a.account_type, a.risk_tier, a.country;

CREATE OR REPLACE VIEW vw_anomaly_dashboard AS
SELECT
    anomaly_type, severity,
    COUNT(*)                        AS occurrence_count,
    COUNT(*) FILTER (WHERE NOT is_resolved) AS unresolved_count,
    DATE(detected_at)               AS detection_date,
    AVG(CASE WHEN is_resolved THEN
        EXTRACT(EPOCH FROM (resolved_at - detected_at))/3600 END) AS avg_resolution_hrs
FROM audit_anomaly_log
GROUP BY anomaly_type, severity, DATE(detected_at)
ORDER BY occurrence_count DESC;

CREATE OR REPLACE VIEW vw_pipeline_health AS
SELECT
    pipeline_name,
    COUNT(*)                                        AS total_runs,
    COUNT(*) FILTER (WHERE status = 'SUCCESS')      AS successful,
    COUNT(*) FILTER (WHERE status = 'FAILED')       AS failed,
    ROUND(100.0 * COUNT(*) FILTER (WHERE sla_met) / NULLIF(COUNT(*), 0), 2) AS sla_met_pct,
    SUM(records_processed)                          AS total_records,
    SUM(schema_violations)                          AS total_schema_violations,
    MAX(completed_at)                               AS last_run
FROM audit_pipeline_log
GROUP BY pipeline_name
ORDER BY last_run DESC;

CREATE OR REPLACE VIEW vw_data_lineage AS
SELECT
    gl.lineage_id, gl.source_system, gl.source_table,
    gl.target_table, gl.transformation_type,
    gl.data_owner, gl.steward, gl.last_updated,
    COUNT(DISTINCT t.transaction_id) AS records_flowing
FROM governance_data_lineage gl
LEFT JOIN fact_transactions t ON gl.target_table = 'fact_transactions'
WHERE gl.is_active = TRUE
GROUP BY gl.lineage_id, gl.source_system, gl.source_table,
         gl.target_table, gl.transformation_type,
         gl.data_owner, gl.steward, gl.last_updated;

CREATE OR REPLACE VIEW vw_governance_quality_summary AS
SELECT
    qr.table_name, qr.column_name, qr.rule_type, qr.severity,
    COUNT(sd.drift_id) AS violations_detected,
    MAX(sd.detected_at) AS last_violation
FROM governance_quality_rules qr
LEFT JOIN audit_schema_drift_log sd ON qr.table_name = sd.table_name
    AND qr.column_name = sd.column_name
WHERE qr.is_active = TRUE
GROUP BY qr.table_name, qr.column_name, qr.rule_type, qr.severity;

-- ============================================================
-- SEED: GOVERNANCE LINEAGE & QUALITY RULES
-- ============================================================
INSERT INTO governance_data_lineage (
    source_system, source_table, target_table,
    transformation_type, column_mappings, data_owner, steward
) VALUES
('SYNTHETIC_GENERATOR', 'raw_accounts',   'dim_accounts',      'FULL_LOAD',   'account_id, type, country', 'Data Engineering', 'Raja Palagummi'),
('SYNTHETIC_GENERATOR', 'raw_merchants',  'dim_merchants',     'FULL_LOAD',   'merchant_id, category',     'Data Engineering', 'Raja Palagummi'),
('SYNTHETIC_GENERATOR', 'raw_events',     'fact_transactions', 'INCREMENTAL', 'all fields',                'Data Engineering', 'Raja Palagummi'),
('SYSTEM',              'fact_transactions', 'audit_anomaly_log', 'TRIGGER',  'anomaly fields',            'Risk Team',        'SYSTEM'),
('SYSTEM',              'audit_anomaly_log', 'kpi_daily_snapshots', 'AGGREGATE', 'counts, rates',          'Analytics',        'SYSTEM')
ON CONFLICT DO NOTHING;

INSERT INTO governance_quality_rules (
    table_name, column_name, rule_type, rule_definition, severity
) VALUES
('fact_transactions', 'amount',           'RANGE_CHECK',    'amount > 0',                           'HIGH'),
('fact_transactions', 'currency',         'VALUE_SET',      'currency IN (USD,GBP,EUR,CAD,AUD)',     'HIGH'),
('fact_transactions', 'status',           'VALUE_SET',      'status IN (completed,pending,failed,reversed)', 'HIGH'),
('fact_transactions', 'account_id',       'REFERENTIAL',    'EXISTS in dim_accounts',                'CRITICAL'),
('fact_transactions', 'merchant_id',      'REFERENTIAL',    'EXISTS in dim_merchants',               'CRITICAL'),
('dim_accounts',      'risk_tier',        'VALUE_SET',      'risk_tier IN (LOW,MEDIUM,HIGH)',         'MEDIUM'),
('fact_transactions', 'processing_ms',    'RANGE_CHECK',    'processing_ms BETWEEN 1 AND 30000',     'LOW'),
('fact_transactions', 'ip_country',       'GEO_VALIDATION', 'ip_country matches account country',    'HIGH')
ON CONFLICT DO NOTHING;

INSERT INTO dim_payment_methods (method_id, method_name, processing_fee_pct, max_limit) VALUES
('PMT001', 'debit',  0.0015, 25000),
('PMT002', 'credit', 0.0250, 50000),
('PMT003', 'wire',   0.0050, 500000),
('PMT004', 'ACH',    0.0008, 100000),
('PMT005', 'crypto', 0.0100, 1000000)
ON CONFLICT DO NOTHING;
