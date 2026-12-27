-- 03_snowflake_data_loading.sql
-- Initial load of ONE immutable delivery. Run in Snowsight after 02.
-- Do not change the delivery ID and append another full snapshot to these tables.
USE ROLE SYSADMIN;
USE WAREHOUSE FRAUD_WH;
USE DATABASE FRAUD_PLATFORM;
USE SCHEMA STAGING;

-- 1. Inspect the manifest. It must contain all five expected tables.
SELECT $1 AS manifest
FROM @DATABRICKS_EXPORT_STAGE/deliveries/20261227T023235Z_3531063f/_READY.json
(FILE_FORMAT => 'FRAUD_PLATFORM.STAGING.JSON_FORMAT');

-- 2. Discover only Parquet files, infer schema from an actual Parquet file,
-- create target tables, and load only the selected delivery.
-- Run this entire anonymous block as a single statement.
EXECUTE IMMEDIATE $$
DECLARE
    delivery VARCHAR DEFAULT '20261227T023235Z_3531063f';
    stage_name VARCHAR DEFAULT '@FRAUD_PLATFORM.STAGING.DATABRICKS_EXPORT_STAGE/';
    prefix VARCHAR;
    target_name VARCHAR;
    file_name VARCHAR;
    stmt VARCHAR;
    list_id VARCHAR;
    file_count INTEGER;
    missing_file EXCEPTION (-20001, 'Expected exactly one Parquet file per table for this lab.');
    mappings CURSOR FOR SELECT column1 AS source_name, column2 AS target_name FROM VALUES
        ('daily_fraud_metrics', 'FRAUD_PLATFORM.ANALYTICS.DAILY_FRAUD_METRICS'),
        ('merchant_fraud_metrics', 'FRAUD_PLATFORM.ANALYTICS.MERCHANT_FRAUD_METRICS'),
        ('fraud_predictions', 'FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS'),
        ('feature_drift_metrics', 'FRAUD_PLATFORM.ML.FEATURE_DRIFT_METRICS'),
        ('model_monitoring', 'FRAUD_PLATFORM.ML.MODEL_MONITORING');
BEGIN
    FOR rec IN mappings DO
        prefix := stage_name || 'deliveries/' || delivery || '/' || rec.source_name || '/';
        target_name := rec.target_name;
        stmt := 'LIST ' || prefix || ' PATTERN = ''.*[.]parquet$''';
        EXECUTE IMMEDIATE :stmt;
        list_id := SQLID;
        SELECT COUNT(*), MIN(SPLIT_PART("name", '/', -1))
          INTO :file_count, :file_name
          FROM TABLE(RESULT_SCAN(:list_id));
        IF (file_count <> 1) THEN
            RAISE missing_file;
        END IF;
        stmt := 'CREATE TABLE IF NOT EXISTS ' || target_name ||
            ' USING TEMPLATE (SELECT ARRAY_AGG(OBJECT_CONSTRUCT(''COLUMN_NAME'', COLUMN_NAME, ''TYPE'', TYPE, ''NULLABLE'', NULLABLE)) WITHIN GROUP (ORDER BY ORDER_ID) FROM TABLE(INFER_SCHEMA(LOCATION => ''' || prefix || file_name ||
            ''', FILE_FORMAT => ''FRAUD_PLATFORM.STAGING.PARQUET_FORMAT'', IGNORE_CASE => TRUE)))';
        EXECUTE IMMEDIATE :stmt;
        stmt := 'COPY INTO ' || target_name || ' FROM ' || prefix ||
            ' FILE_FORMAT = (FORMAT_NAME = ''FRAUD_PLATFORM.STAGING.PARQUET_FORMAT'') PATTERN = ''.*[.]parquet$'' MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT FORCE = FALSE';
        EXECUTE IMMEDIATE :stmt;
    END FOR;
    RETURN 'Initial COPY completed; inspect reconciliation below.';
END;
$$;

-- 3. Compare destination counts with the actual manifest.
WITH expected AS (
    SELECT t.value:table::VARCHAR AS table_name,
           t.value:rows::NUMBER AS expected_rows
    FROM @DATABRICKS_EXPORT_STAGE/deliveries/20261227T023235Z_3531063f/_READY.json
         (FILE_FORMAT => 'FRAUD_PLATFORM.STAGING.JSON_FORMAT') m,
         LATERAL FLATTEN(INPUT => m.$1:tables) t
), actual AS (
    SELECT 'daily_fraud_metrics' AS table_name, COUNT(*) AS actual_rows FROM FRAUD_PLATFORM.ANALYTICS.DAILY_FRAUD_METRICS
    UNION ALL SELECT 'merchant_fraud_metrics', COUNT(*) FROM FRAUD_PLATFORM.ANALYTICS.MERCHANT_FRAUD_METRICS
    UNION ALL SELECT 'fraud_predictions', COUNT(*) FROM FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS
    UNION ALL SELECT 'feature_drift_metrics', COUNT(*) FROM FRAUD_PLATFORM.ML.FEATURE_DRIFT_METRICS
    UNION ALL SELECT 'model_monitoring', COUNT(*) FROM FRAUD_PLATFORM.ML.MODEL_MONITORING
)
SELECT COALESCE(e.table_name,a.table_name) AS table_name, expected_rows, actual_rows,
       IFF(expected_rows = actual_rows, 'PASS', 'FAIL') AS status
FROM expected e FULL OUTER JOIN actual a ON e.table_name = a.table_name
ORDER BY table_name;

-- 4. Query the native Snowflake table.
SELECT transaction_id, fraud_score, predicted_fraud, decision_threshold, model_version
FROM FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS
ORDER BY fraud_score DESC LIMIT 10;

-- Optional: inspect inferred target schema and load history.
DESC TABLE FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS;
SELECT * FROM TABLE(FRAUD_PLATFORM.INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS',
    START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())
));
