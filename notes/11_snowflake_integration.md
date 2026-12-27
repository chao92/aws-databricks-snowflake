# Snowflake integration — implementation log

## Deployment

Created the Snowflake account in AWS Ohio; existing S3 and Databricks are in Oregon. Created FRAUD_WH, FRAUD_PLATFORM and STAGING, ANALYTICS, ML schemas. The actual warehouse was adaptive, despite the initial standard-style setup instructions.

Notebook 10 exports five Delta snapshots into separate table folders under a versioned delivery path, with a JSON readiness manifest written last after read-back checks. Spark commit markers are not business data. A new delivery is a full snapshot, not CDC.

Configured an independent AWS read-only role and prefix-scoped policy. Created FRAUD_S3_INTEGRATION, obtained Snowflake IAM principal and External ID, updated role trust and narrowly extended the existing RCP. Created PARQUET_FORMAT, JSON_FORMAT and DATABRICKS_EXPORT_STAGE. LIST and subsequent file reads worked.

## Loading and verification

03 uses LIST to discover exactly one Parquet file per table, INFER_SCHEMA and CREATE TABLE USING TEMPLATE, then COPY INTO with case-insensitive field matching, abort-on-error and FORCE=FALSE. This is the initial load of one delivery. Do not append another full snapshot into the same targets.

| Table | Manifest / target rows |
|---|---:|
| DAILY_FRAUD_METRICS | 35 / 35 |
| MERCHANT_FRAUD_METRICS | 500 / 500 |
| FRAUD_PREDICTIONS | 10000 / 10000 |
| FEATURE_DRIFT_METRICS | 18 / 18 |
| MODEL_MONITORING | 1 / 1 |
| Total | 10554 / 10554 |

COPY_HISTORY for predictions showed 10,000 parsed and loaded, 124,713 bytes, no first error message. Counts do not prove every field matches; optional 05 adds a prediction-level comparison.

## CDC and orchestration

04 creates an isolated lab with five prediction rows. An accidental Run All was addressed by rerunning in CDC_LAB_V2, not by modifying the original business tables. The standard stream showed four rows: an INSERT, UPDATE represented by DELETE/INSERT with the same row ID, and a true DELETE. Root task MERGE ignores the update before-image, applies the after-image and true deletes. Child task audits bidirectional differences and unique keys.

Both tasks succeeded with the same graph run group. Reported scheduled-to-completion interval for the first graph was about 3.47 seconds. The audit showed five rows on each side and zero mismatches; stream remaining count was zero. A second manual run without new changes produced another PASS audit record with unchanged business rows.

## Operations

Run sections separately because EXECUTE TASK is asynchronous. Check history and audit before repeating or suspending. Root had no recurring schedule. User confirmed completion of shutdown after adaptive warehouse SUSPEND failed; adaptive warehouse uses DISABLE/ENABLE instead. Task SUSPEND still applies. Verify actual task and warehouse state before leaving the account idle. Storage can still incur charges.
