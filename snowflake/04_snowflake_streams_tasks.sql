-- 04_snowflake_streams_tasks.sql
-- Run numbered sections separately. All writes are confined to CDC_LAB_V2.
-- Setup is non-destructive; for a fresh experiment use a new schema name throughout.
-- Do not run test mutations again after the lab has been completed.

-- 1. Grant task execution privilege (account-level; use a dedicated role in production).
USE ROLE ACCOUNTADMIN;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE SYSADMIN;
USE ROLE SYSADMIN;
USE WAREHOUSE FRAUD_WH;
CREATE SCHEMA IF NOT EXISTS FRAUD_PLATFORM.CDC_LAB_V2;
USE SCHEMA FRAUD_PLATFORM.CDC_LAB_V2;

-- 2. Seed isolated source and target tables. Copy only five real prediction rows.
CREATE TABLE IF NOT EXISTS PREDICTION_SOURCE AS
SELECT transaction_id, fraud_score, predicted_fraud, decision_threshold, model_version
FROM FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS
WHERE model_version = 1
QUALIFY ROW_NUMBER() OVER (ORDER BY transaction_id) <= 5;
CREATE TABLE IF NOT EXISTS PREDICTION_CURRENT AS
SELECT * FROM PREDICTION_SOURCE;
CREATE STREAM IF NOT EXISTS PREDICTION_CHANGES ON TABLE PREDICTION_SOURCE;
CREATE TABLE IF NOT EXISTS TASK_AUDIT (
    checked_at TIMESTAMP_LTZ,
    source_rows NUMBER,
    target_rows NUMBER,
    mismatch_rows NUMBER,
    status VARCHAR
);
SELECT * FROM PREDICTION_SOURCE ORDER BY transaction_id;
SELECT * FROM PREDICTION_CHANGES;

-- 3. Run once: mutate three distinct keys. The source has a stable unique key.
-- Update one existing row, delete another, insert one new synthetic row.
UPDATE PREDICTION_SOURCE
SET fraud_score = 0.99, predicted_fraud = 1
WHERE transaction_id = (SELECT MIN(transaction_id) FROM PREDICTION_SOURCE);
DELETE FROM PREDICTION_SOURCE
WHERE transaction_id = (SELECT MAX(transaction_id) FROM PREDICTION_SOURCE);
INSERT INTO PREDICTION_SOURCE
    (transaction_id, fraud_score, predicted_fraud, decision_threshold, model_version)
SELECT 'CDC_LAB_V2_NEW_001', 0.95, 1, decision_threshold, model_version
FROM PREDICTION_SOURCE
WHERE transaction_id <> 'CDC_LAB_V2_NEW_001'
ORDER BY transaction_id LIMIT 1;

-- Screenshot 11: expected 4 CDC rows (UPDATE pair, DELETE, INSERT).
-- A SELECT does not advance a stream offset.
SELECT transaction_id, fraud_score, predicted_fraud,
       METADATA$ACTION AS cdc_action, METADATA$ISUPDATE AS is_update,
       METADATA$ROW_ID AS row_id
FROM PREDICTION_CHANGES ORDER BY transaction_id, cdc_action;

-- 4. Create a manually triggered two-task graph.
-- Root remains suspended and has no schedule. No automatic recurring compute.
-- This lab assumes transaction_id is unique and immutable in the source.
-- Ignore update before-images; keep update after-images and actual deletes.
CREATE TASK IF NOT EXISTS CDC_APPLY_TASK
    WAREHOUSE = FRAUD_WH
    USER_TASK_TIMEOUT_MS = 300000
AS
MERGE INTO FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_CURRENT t
USING (
    SELECT transaction_id, fraud_score, predicted_fraud, decision_threshold,
           model_version, METADATA$ACTION AS cdc_action
    FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_CHANGES
    WHERE METADATA$ACTION = 'INSERT'
       OR (METADATA$ACTION = 'DELETE' AND NOT METADATA$ISUPDATE)
) s
ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.cdc_action = 'DELETE' THEN DELETE
WHEN MATCHED AND s.cdc_action = 'INSERT' THEN UPDATE SET
    t.fraud_score = s.fraud_score,
    t.predicted_fraud = s.predicted_fraud,
    t.decision_threshold = s.decision_threshold,
    t.model_version = s.model_version
WHEN NOT MATCHED AND s.cdc_action = 'INSERT' THEN INSERT
    (transaction_id, fraud_score, predicted_fraud, decision_threshold, model_version)
VALUES (s.transaction_id, s.fraud_score, s.predicted_fraud, s.decision_threshold, s.model_version);

CREATE TASK IF NOT EXISTS CDC_VERIFY_TASK
    WAREHOUSE = FRAUD_WH
    USER_TASK_TIMEOUT_MS = 300000
    AFTER FRAUD_PLATFORM.CDC_LAB_V2.CDC_APPLY_TASK
AS
INSERT INTO FRAUD_PLATFORM.CDC_LAB_V2.TASK_AUDIT
WITH diffs AS (
    SELECT * FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_SOURCE
    MINUS
    SELECT * FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_CURRENT
), reverse_diffs AS (
    SELECT * FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_CURRENT
    MINUS
    SELECT * FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_SOURCE
), stats AS (
    SELECT
      (SELECT COUNT(*) FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_SOURCE) AS source_rows,
      (SELECT COUNT(*) FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_CURRENT) AS target_rows,
      (SELECT COUNT(*) FROM diffs) + (SELECT COUNT(*) FROM reverse_diffs) AS mismatch_rows,
      (SELECT COUNT(DISTINCT transaction_id) FROM FRAUD_PLATFORM.CDC_LAB_V2.PREDICTION_CURRENT) AS distinct_keys
)
SELECT CURRENT_TIMESTAMP(), source_rows, target_rows, mismatch_rows,
       IFF(source_rows = target_rows AND mismatch_rows = 0 AND target_rows = distinct_keys, 'PASS', 'FAIL')
FROM stats;

ALTER TASK CDC_VERIFY_TASK RESUME;
SHOW TASKS IN SCHEMA FRAUD_PLATFORM.CDC_LAB_V2;

-- 5. Execute root once. EXECUTE TASK is asynchronous; inspect history in section 6.
EXECUTE TASK FRAUD_PLATFORM.CDC_LAB_V2.CDC_APPLY_TASK;

-- 6. Run separately after both tasks have finished. Repeat history query as needed.
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE, GRAPH_RUN_GROUP_ID
FROM TABLE(FRAUD_PLATFORM.INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('hour', -2, CURRENT_TIMESTAMP()),
    RESULT_LIMIT => 1000
))
WHERE DATABASE_NAME = 'FRAUD_PLATFORM' AND SCHEMA_NAME = 'CDC_LAB_V2'
AND NAME IN ('CDC_APPLY_TASK','CDC_VERIFY_TASK')
ORDER BY SCHEDULED_TIME DESC;
SELECT * FROM TASK_AUDIT ORDER BY checked_at DESC;
SELECT * FROM PREDICTION_CURRENT ORDER BY transaction_id;
SELECT COUNT(*) AS unconsumed_changes FROM PREDICTION_CHANGES;
-- Expected: both tasks SUCCEEDED, audit PASS (5,5,0), stream count 0.
-- Audit FAIL is a logical failure even if the SQL task itself succeeded.

-- 7. Optional idempotency test: only after section 6 succeeds.
-- Run this statement separately, then repeat section 6 after completion.
-- EXECUTE TASK FRAUD_PLATFORM.CDC_LAB_V2.CDC_APPLY_TASK;
-- Expected: unchanged target (5 rows), stream 0, an additional PASS audit row.
-- For a genuinely failed graph only, after fixing the cause:
-- EXECUTE TASK FRAUD_PLATFORM.CDC_LAB_V2.CDC_APPLY_TASK RETRY LAST;

-- 8. After screenshots and after all task runs finish, disable child and root.
-- Root was never resumed, so there is no recurring schedule.
ALTER TASK CDC_APPLY_TASK SUSPEND;
ALTER TASK CDC_VERIFY_TASK SUSPEND;
-- Optional: stop warehouse when not needed; existing tables remain intact.
-- ALTER WAREHOUSE FRAUD_WH SUSPEND;
-- Keep lab objects for evidence. Do not drop production tables.
USE ROLE SYSADMIN;

ALTER TASK FRAUD_PLATFORM.CDC_LAB.CDC_APPLY_TASK SUSPEND;
ALTER TASK FRAUD_PLATFORM.CDC_LAB.CDC_VERIFY_TASK SUSPEND;

ALTER TASK FRAUD_PLATFORM.CDC_LAB_V2.CDC_APPLY_TASK SUSPEND;
ALTER TASK FRAUD_PLATFORM.CDC_LAB_V2.CDC_VERIFY_TASK SUSPEND;

ALTER WAREHOUSE FRAUD_WH DISABLE;