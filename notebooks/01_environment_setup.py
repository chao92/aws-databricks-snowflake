# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 — Environment Setup
# MAGIC AWS + Databricks Fraud Detection Lakehouse
# MAGIC
# MAGIC **Prerequisites:** Serverless compute, Unity Catalog, and external location `fraud_s3_location` with read/write access. File events are optional for this lab.
# MAGIC
# MAGIC This notebook creates a catalog, four schemas, an external volume for raw data, and a managed volume for pipeline state. Run cells in order.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify compute and Unity Catalog

# COMMAND ----------

print("Spark version:", spark.version)
display(spark.sql("SHOW CATALOGS"))
display(spark.sql("SELECT current_catalog(), current_schema(), current_user()"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Project configuration
# MAGIC Set the bucket widget to your actual bucket name. Do not commit real environment identifiers to a public repository.

# COMMAND ----------

import re
dbutils.widgets.text("s3_bucket", "", "AWS S3 bucket name")

# COMMAND ----------


bucket = dbutils.widgets.get("s3_bucket").strip()
assert re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket), "Enter the S3 bucket name in the widget above, then rerun this cell."
raw_s3_uri = f"s3://{bucket}/raw/"
raw_path = "/Volumes/fraud_platform/bronze/raw_data/"
state_path = "/Volumes/fraud_platform/bronze/pipeline_state/"
print("Configuration ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create the project catalog
# MAGIC Uses the workspace/metastore default managed storage. If no managed storage is available, stop and configure it before continuing.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS fraud_platform
# MAGIC COMMENT 'Enterprise Fraud Detection Lakehouse on AWS';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create schemas — Medallion architecture and ML

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_platform.bronze COMMENT 'Raw ingestion layer';
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_platform.silver COMMENT 'Cleaned and validated data layer';
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_platform.gold COMMENT 'Business analytics and feature engineering layer';
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_platform.ml COMMENT 'Machine learning and prediction layer';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN fraud_platform;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create external volume
# MAGIC Maps a governed /Volumes path to the existing S3 raw prefix. No data is copied.

# COMMAND ----------

spark.sql(f"""
CREATE EXTERNAL VOLUME IF NOT EXISTS fraud_platform.bronze.raw_data
LOCATION '{raw_s3_uri}'
COMMENT 'Raw transaction files stored in AWS S3'
""")
volume_details = spark.sql("DESCRIBE VOLUME fraud_platform.bronze.raw_data")
display(volume_details)
# IF NOT EXISTS can reuse a volume pointing elsewhere: verify before writing.
volume_info = volume_details.first().asDict()
actual_location = volume_info.get("storage_location")
assert actual_location and actual_location.rstrip("/") == raw_s3_uri.rstrip("/"), f"Existing volume location differs from expected: {actual_location}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Create managed volume for pipeline state
# MAGIC Keep checkpoints and schema metadata separate from raw input files.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS fraud_platform.bronze.pipeline_state
# MAGIC COMMENT 'Auto Loader checkpoints and schema metadata';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN fraud_platform.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Test S3 write, list and read
# MAGIC Writes a uniquely named test file to avoid overwriting existing data.

# COMMAND ----------

from uuid import uuid4

message = "Hello Databricks on AWS!"
test_file = raw_path + f"connection_test_{uuid4().hex}.txt"
assert dbutils.fs.put(test_file, message, False), "Write failed"
print("WRITE: PASS")
display(dbutils.fs.ls(raw_path))
assert dbutils.fs.head(test_file) == message, "Read content mismatch"
print("LIST / READ: PASS")
print("Test file:", test_file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Verify in AWS Console
# MAGIC Open the S3 bucket, then the `raw/` prefix. Confirm the test file exists. Run the next cell only after checking it.

# COMMAND ----------

assert dbutils.fs.rm(test_file), "Test file deletion failed"
assert not any(f.path == test_file for f in dbutils.fs.ls(raw_path)), "Test file still exists"
print("DELETE: PASS")
print("Environment setup and notebook-level S3 validation complete.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Next steps
# MAGIC - Generate synthetic fraud transaction files under `raw/transactions/`.
# MAGIC - Use Auto Loader with directory listing (file events disabled).
# MAGIC - Store checkpoints in the managed `pipeline_state` volume.
# MAGIC - Create Bronze, Silver and Gold Delta tables.
# MAGIC
# MAGIC **Note:** This notebook does not configure IAM, SCP, RCP, file events or create any transaction tables. Those are separate steps.
