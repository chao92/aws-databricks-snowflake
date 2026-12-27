
-- 02_snowflake_storage_integration.sql
-- AWS S3 and Snowflake integration

-- =====================================================
-- 1. Create storage integration
-- =====================================================

USE ROLE ACCOUNTADMIN;

CREATE STORAGE INTEGRATION IF NOT EXISTS FRAUD_S3_INTEGRATION
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN =
        'arn:aws:iam::191261937364:role/SnowflakeS3ReadRole'
    STORAGE_ALLOWED_LOCATIONS = (
        's3://ey-fraud-lakehouse-dax/snowflake_exchange/'
    )
    COMMENT = 'Read-only integration for Databricks fraud data exports';

-- Retrieve Snowflake IAM identity and external ID
DESC STORAGE INTEGRATION FRAUD_S3_INTEGRATION;


-- =====================================================
-- 2. Grant integration permissions
-- =====================================================

GRANT USAGE
ON INTEGRATION FRAUD_S3_INTEGRATION
TO ROLE SYSADMIN;


-- =====================================================
-- 3. Set session context
-- =====================================================

USE ROLE SYSADMIN;
USE WAREHOUSE FRAUD_WH;
USE DATABASE FRAUD_PLATFORM;
USE SCHEMA STAGING;


-- =====================================================
-- 4. Create file formats
-- =====================================================

CREATE FILE FORMAT IF NOT EXISTS PARQUET_FORMAT
    TYPE = PARQUET;

CREATE FILE FORMAT IF NOT EXISTS JSON_FORMAT
    TYPE = JSON;


-- =====================================================
-- 5. Create external stage
-- =====================================================

CREATE STAGE IF NOT EXISTS DATABRICKS_EXPORT_STAGE
    URL = 's3://ey-fraud-lakehouse-dax/snowflake_exchange/'
    STORAGE_INTEGRATION = FRAUD_S3_INTEGRATION
    FILE_FORMAT = PARQUET_FORMAT;


-- =====================================================
-- 6. Validate S3 listing permissions
-- =====================================================

LIST @FRAUD_PLATFORM.STAGING.DATABRICKS_EXPORT_STAGE;


-- =====================================================
-- 7. Validate JSON manifest access
-- =====================================================

SELECT $1 AS manifest
FROM @DATABRICKS_EXPORT_STAGE/deliveries/20261227T023235Z_3531063f/_READY.json
(
    FILE_FORMAT => 'FRAUD_PLATFORM.STAGING.JSON_FORMAT'
);


-- =====================================================
-- 8. Validate Parquet data access
-- =====================================================

SELECT
    METADATA$FILENAME AS source_file,
    $1 AS record
FROM @DATABRICKS_EXPORT_STAGE/deliveries/20261227T023235Z_3531063f/daily_fraud_metrics/
(
    FILE_FORMAT => 'FRAUD_PLATFORM.STAGING.PARQUET_FORMAT',
    PATTERN => '.*[.]parquet$'
)
LIMIT 5;
