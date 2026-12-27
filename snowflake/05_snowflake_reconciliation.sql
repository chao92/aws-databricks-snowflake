-- OPTIONAL, read-only extension; not executed in original lab.
-- Replace DELIVERY_ID; compare prediction keys and selected values for the initial delivery only.
USE ROLE SYSADMIN;
USE WAREHOUSE FRAUD_WH;
USE SCHEMA FRAUD_PLATFORM.STAGING;
WITH source_data AS (
 SELECT $1:transaction_id::VARCHAR AS transaction_id,
 $1:model_name::VARCHAR AS model_name, $1:model_version::NUMBER AS model_version,
 $1:gold_version::NUMBER AS gold_version, $1:fraud_score::DOUBLE AS fraud_score,
 $1:predicted_fraud::NUMBER AS predicted_fraud, $1:decision_threshold::DOUBLE AS decision_threshold
 FROM @DATABRICKS_EXPORT_STAGE/deliveries/<DELIVERY_ID>/fraud_predictions/
 (FILE_FORMAT=>'FRAUD_PLATFORM.STAGING.PARQUET_FORMAT', PATTERN=>'.*[.]parquet$')
), target_data AS (
 SELECT transaction_id, model_name, model_version, gold_version, fraud_score, predicted_fraud, decision_threshold
 FROM FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS
), differences AS (
 SELECT s.transaction_id AS source_id,t.transaction_id AS target_id,
 IFF(s.transaction_id IS NULL OR t.transaction_id IS NULL OR
 s.predicted_fraud IS DISTINCT FROM t.predicted_fraud OR
 s.fraud_score IS NULL OR t.fraud_score IS NULL OR ABS(s.fraud_score-t.fraud_score)>1e-10 OR
 s.decision_threshold IS NULL OR t.decision_threshold IS NULL OR ABS(s.decision_threshold-t.decision_threshold)>1e-10,1,0) AS mismatch
 FROM source_data s FULL OUTER JOIN target_data t USING(transaction_id,model_name,model_version,gold_version)
)
SELECT (SELECT COUNT(*) FROM source_data) AS source_rows,
 (SELECT COUNT(*) FROM target_data) AS target_rows,
 COALESCE(SUM(mismatch),0) AS mismatched_join_rows
FROM differences;
-- Separately verify uniqueness; join-based reconciliation alone can mask duplicate keys.
SELECT transaction_id,model_name,model_version,gold_version,COUNT(*) AS n
FROM FRAUD_PLATFORM.ML.FRAUD_PREDICTIONS GROUP BY ALL HAVING COUNT(*)>1;
