# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 — Bronze ingestion with Auto Loader
# MAGIC Run notebooks 01 and 02 (batch 001) first. This notebook ingests immutable JSON transaction files into a managed Delta table using Structured Streaming on Serverless. Run one cell at a time. Do not publish another batch while ingestion is running.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration and source inspection
# MAGIC One stable source, target and checkpoint for all batches. Never delete the checkpoint to retry a failed run.

# COMMAND ----------

from pyspark.sql import functions as F, types as T

raw_path = "/Volumes/fraud_platform/bronze/raw_data/"
source_path = raw_path + "transactions/"
state_path = "/Volumes/fraud_platform/bronze/pipeline_state/"
checkpoint_path = state_path + "transactions_bronze/checkpoint/"
schema_path = state_path + "transactions_bronze/schema/"
target = "fraud_platform.bronze.transactions_raw"
spark.conf.set("spark.sql.session.timeZone", "UTC")
expected_batches = {"001": 60000, "002": 30000, "003": 10070}
entries = dbutils.fs.ls(source_path)
display(entries)
published = []
for entry in entries:
    name = entry.name.rstrip("/")
    if not name.startswith("batch_"):
        continue
    batch = name.removeprefix("batch_")
    assert batch in expected_batches, f"Unexpected batch: {name}"
    files = dbutils.fs.ls(entry.path)
    assert any(f.name == "_SUCCESS" for f in files), f"Incomplete batch: {name}"
    assert any(f.name.startswith("part-") and f.name.endswith(".json") for f in files), f"No JSON files: {name}"
    published.append(batch)
assert published, "Publish batch 001 using notebook 02 first."
expected_total = sum(expected_batches[b] for b in published)
print(f"Published batches: {sorted(published)}; expected total: {expected_total:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create the managed Bronze Delta table
# MAGIC Keep the event timestamp as STRING so invalid timestamps survive into Silver. Preserve duplicates, nulls and negative amounts. Capture unexpected fields/type mismatches in _rescued_data and malformed JSON in _corrupt_record.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target} (
  transaction_id STRING,
  customer_id STRING,
  merchant_id STRING,
  transaction_timestamp STRING,
  transaction_amount DOUBLE,
  currency STRING,
  transaction_type STRING,
  country STRING,
  device_id STRING,
  is_fraud INT,
  _corrupt_record STRING,
  _rescued_data STRING,
  source_file STRING,
  source_batch STRING,
  source_file_modification_time TIMESTAMP,
  ingestion_timestamp TIMESTAMP
) USING DELTA
COMMENT 'Append-only Bronze transactions from immutable raw JSON files'
""")
# Refuse to append to a populated table if the checkpoint is missing.
before = spark.table(target).count()
dbutils.fs.mkdirs(state_path + "transactions_bronze/")
checkpoint_exists = any(f.name.rstrip('/') == 'checkpoint' for f in dbutils.fs.ls(state_path + 'transactions_bronze/'))
if before > 0:
    assert checkpoint_exists, "Populated target without checkpoint. Stop and investigate; restarting could duplicate rows."
print(f"Bronze rows before ingestion: {before:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define Auto Loader source and metadata
# MAGIC cloudFiles discovers new files; directory listing avoids SNS/SQS and managed file events. Use explicit schema with rescue mode. The source is the transactions root, not an individual batch directory.

# COMMAND ----------

transaction_schema = T.StructType([
    T.StructField("transaction_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("transaction_timestamp", T.StringType()),
    T.StructField("transaction_amount", T.DoubleType()),
    T.StructField("currency", T.StringType()),
    T.StructField("transaction_type", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("is_fraud", T.IntegerType()),
    T.StructField("_corrupt_record", T.StringType()),
])
raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .option("mode", "PERMISSIVE")
    .option("cloudFiles.useNotifications", "false")
    .option("cloudFiles.useManagedFileEvents", "false")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.allowOverwrites", "false")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "part-*.json")
    .schema(transaction_schema)
    .load(source_path)
)
bronze_stream = raw_stream.select(
    *[F.col(f.name) for f in transaction_schema.fields],
    F.col("_rescued_data"),
    F.col("_metadata.file_path").alias("source_file"),
    F.regexp_extract(F.col("_metadata.file_path"), r"/batch_([0-9]{3})/", 1).alias("source_batch"),
    F.col("_metadata.file_modification_time").alias("source_file_modification_time"),
    F.current_timestamp().alias("ingestion_timestamp"),
)
bronze_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Run incremental ingestion
# MAGIC AvailableNow processes available input and stops; compatible with Serverless notebooks. Reuse the same checkpoint and target every run. Auto Loader tracks files, not business transaction IDs.

# COMMAND ----------

def ingest_available():
    query = (
        bronze_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    print("AvailableNow completed successfully.")

ingest_available()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate Bronze rows and inspect metadata
# MAGIC Counts are specific to our synthetic dataset. Do not deduplicate in Bronze. All 70 intentional defects in batch 003 should remain present.

# COMMAND ----------

bronze = spark.table(target)
after = bronze.count()
print(f"Before: {before:,}; After: {after:,}; Added: {after-before:,}")
counts = bronze.groupBy("source_batch").count().orderBy("source_batch")
display(counts)
actual_batches = {r['source_batch']: r['count'] for r in counts.collect()}
assert actual_batches == {b: expected_batches[b] for b in published}, f"Unexpected batch counts: {actual_batches}"
assert after == expected_total
print("PASS: all published batches have expected row counts")
display(bronze.agg(
    F.count('*').alias('physical_rows'),
    F.countDistinct('transaction_id').alias('unique_transaction_ids'),
    F.count('_rescued_data').alias('rescued_rows'),
    F.count('_corrupt_record').alias('corrupt_json_rows'),
    F.count(F.when(F.col('customer_id').isNull(), 1)).alias('missing_customer_rows'),
    F.count(F.when(F.col('transaction_amount') < 0, 1)).alias('negative_amount_rows'),
    F.count(F.when(F.expr('try_cast(transaction_timestamp AS TIMESTAMP)').isNull(), 1)).alias('invalid_timestamp_rows')
))
display(bronze.select('transaction_id','transaction_amount','is_fraud','source_batch','source_file','ingestion_timestamp').limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Verify idempotency with no new files
# MAGIC This deliberately runs the stream a second time. Do not publish files during this test. It should add zero rows. You can skip this optional cell on later scheduled runs to save compute.

# COMMAND ----------

count_before_retry = spark.table(target).count()
ingest_available()
count_after_retry = spark.table(target).count()
assert count_before_retry == count_after_retry, "Unexpected new rows; inspect source changes and checkpoint."
print(f"PASS: retry added {count_after_retry-count_before_retry} rows; total {count_after_retry:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Inspect Delta table and checkpoint

# COMMAND ----------

display(spark.sql(f"DESCRIBE DETAIL {target}"))
display(spark.sql(f"DESCRIBE HISTORY {target}").limit(10))
display(dbutils.fs.ls(checkpoint_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Test incremental arrivals
# MAGIC - First run with batch 001: 60,000 total; retry adds zero.
# MAGIC - Return to notebook 02, choose batch 002, run from parameter-reading cell onward (use repaired append write mode). Return here and rerun from section 1: 90,000 total, +30,000.
# MAGIC - Repeat with batch 003: 100,070 total, +10,070. Bronze retains 40 duplicate rows and 30 invalid business records.
# MAGIC - Never overwrite source files, drop the target, or reset the checkpoint during these tests.
# MAGIC - Notebook 04 will parse timestamps, quarantine invalid records, deduplicate transaction IDs, and enrich with static customer/merchant JSON datasets. Those dimensions are deliberately not ingested by this transaction stream.
# MAGIC
# MAGIC References: [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader), [Serverless streaming](https://docs.databricks.com/aws/en/compute/serverless/streaming), [Schema evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema).
