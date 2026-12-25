# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 — Synthetic Fraud Data Generation
# MAGIC Generate reproducible synthetic customers, merchants and transactions in the external raw volume. Run Notebook 01 first. No real payment or personal data is used.
# MAGIC
# MAGIC Run batch 001 first, then Notebook 03 (Auto Loader). Return here for batches 002 and 003 separately. Do not overwrite files already ingested.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parameters
# MAGIC Select the batch in the Parameters panel. Batch 001: 60,000; 002: 30,000; 003: 10,000 base transactions plus intentional quality defects.

# COMMAND ----------

dbutils.widgets.dropdown("batch_id", "001", ["001", "002", "003"], "Transaction batch")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

batch_id = dbutils.widgets.get("batch_id")
assert batch_id in {"001", "002", "003"}
raw_path = "/Volumes/fraud_platform/bronze/raw_data/"
customers_path = raw_path + "customers/"
merchants_path = raw_path + "merchants/"
transactions_path = raw_path + "transactions/"
batch_path = transactions_path + f"batch_{batch_id}/"
config = {"001": (0, 60000), "002": (60000, 30000), "003": (90000, 10000)}
offset, n = config[batch_id]
seed = 42
# Verify Notebook 01 has created the external volume.
display(dbutils.fs.ls(raw_path))
print(f"Batch {batch_id}: {n:,} base rows; destination: {batch_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Generate dimension datasets
# MAGIC spark.range creates a distributed DataFrame. Hash-derived pseudo-random values are deterministic per ID, independent of partitioning. The data is deliberately synthetic.

# COMMAND ----------

def uniform(key, salt):
    return F.pmod(F.xxhash64(key, F.lit(seed + salt)), F.lit(1000000)).cast("double") / F.lit(1000000.0)

def pick(values, u):
    return F.element_at(F.array(*[F.lit(v) for v in values]), (u * len(values)).cast("int") + 1)

countries = ["US", "CA", "GB", "DE", "SG"]
customers = spark.range(5000).select(
    F.format_string("C%06d", F.col("id")).alias("customer_id"),
    (18 + (uniform(F.col("id"), 1) * 63).cast("int")).alias("customer_age"),
    pick(countries, uniform(F.col("id"), 2)).alias("country"),
    (30 + (uniform(F.col("id"), 3) * 3650).cast("int")).alias("account_age_days")
)
merchants = spark.range(500).select(
    F.format_string("M%05d", F.col("id")).alias("merchant_id"),
    pick(["grocery", "electronics", "travel", "restaurant", "online_retail"], uniform(F.col("id"), 4)).alias("merchant_category"),
    pick(countries, uniform(F.col("id"), 5)).alias("country"),
    F.when(uniform(F.col("id"), 6) < 0.10, "high").when(uniform(F.col("id"), 6) < 0.35, "medium").otherwise("low").alias("risk_level")
)
display(customers.limit(5))
display(merchants.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write dimensions once
# MAGIC Spark JSON output is newline-delimited JSON in a directory of part files, not one JSON array. errorifexists protects existing data. A nonempty output directory without _SUCCESS is treated as an incomplete write and must be inspected manually.

# COMMAND ----------

def write_once(df, path, partitions):

    # Check whether the destination already exists
    parent, name = path.rstrip("/").rsplit("/", 1)

    dbutils.fs.mkdirs(parent)

    exists = any(
        f.name.rstrip("/") == name
        for f in dbutils.fs.ls(parent)
    )

    if exists:
        entries = dbutils.fs.ls(path)

        if (
            any(f.name == "_SUCCESS" for f in entries)
            and any(
                f.name.startswith("part-")
                and f.name.endswith(".json")
                for f in entries
            )
        ):
            print(f"SKIP existing completed output: {path}")
            return

        raise RuntimeError(
            f"Incomplete output detected: {path}. "
            "Inspect before retrying."
        )

    # Write JSON files using Spark Connect
    (
        df.repartition(partitions)
        .write
        .mode("append")
        .option("ignoreNullFields", "false")
        .json(path)
    )

    # Create completion marker if necessary
    if not any(
        f.name == "_SUCCESS"
        for f in dbutils.fs.ls(path)
    ):
        assert dbutils.fs.put(
            path.rstrip("/") + "/_SUCCESS",
            "",
            False
        )

    print(f"WRITE complete: {path}")


write_once(customers, customers_path, 1)
write_once(merchants, merchants_path, 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Generate transactions
# MAGIC Labels are sampled from a risk-dependent probability, rather than assigned independently. High amounts, card-not-present transactions, cross-border activity and high-risk merchants increase fraud probability. The expected overall fraud rate is roughly 0.5%, not an exact quota. Merchant risk is synthetic and available before the transaction; no label-derived features are used.

# COMMAND ----------

def make_transactions(start, count):
    base = spark.range(start, start + count).withColumnRenamed("id", "row_id")
    key = F.col("row_id")
    base = base.withColumn("customer_id", F.format_string("C%06d", (uniform(key, 10) * 5000).cast("long")))\
        .withColumn("merchant_id", F.format_string("M%05d", (uniform(key, 11) * 500).cast("long")))\
        .withColumn("transaction_amount", F.round(F.lit(5.0) - F.log(F.greatest(uniform(key, 12), F.lit(0.000001))) * 110 + F.when(uniform(key, 13) < 0.035, 1200.0).otherwise(0.0), 2))\
        .withColumn("transaction_type", F.when(uniform(key, 14) < 0.35, "card_not_present").otherwise("card_present"))\
        .withColumn("device_id", F.format_string("D%06d", (uniform(key, 15) * 12000).cast("long")))
    c = customers.select("customer_id", F.col("country").alias("customer_country"))
    m = merchants.select("merchant_id", F.col("country").alias("merchant_country"), "risk_level")
    base = base.join(F.broadcast(c), "customer_id").join(F.broadcast(m), "merchant_id")
    base = base.withColumn("country", F.when(uniform(key, 16) < 0.90, F.col("customer_country")).otherwise(F.col("merchant_country")))
    risk = (F.lit(0.0015) + F.when(F.col("transaction_amount") > 1000, 0.055).otherwise(0.0)
            + F.when(F.col("transaction_type") == "card_not_present", 0.002).otherwise(0.0)
            + F.when(F.col("country") != F.col("customer_country"), 0.012).otherwise(0.0)
            + F.when(F.col("risk_level") == "high", 0.007).otherwise(0.0))
    return base.select(
        F.format_string("TX%09d", key).alias("transaction_id"), "customer_id", "merchant_id",
        # Fixed UTC ISO timestamps, increasing by row ID (one transaction per 30 seconds).
        F.date_format(F.timestamp_seconds(F.lit(1764547200) + key * 30), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("transaction_timestamp"),
        "transaction_amount", F.lit("USD").alias("currency"), "transaction_type", "country", "device_id",
        (uniform(key, 17) < risk).cast("int").alias("is_fraud")
    )

# Ensure the literal Z in the serialized timestamp means UTC.
spark.conf.set("spark.sql.session.timeZone", "UTC")
transactions = make_transactions(offset, n)
display(transactions.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate clean data and inspect class imbalance
# MAGIC Validation applies to base records, before intentional defects. The timestamp is a string at ingestion; Silver will parse it to TIMESTAMP and quarantine invalid values.

# COMMAND ----------

summary = transactions.agg(F.count("*").alias("rows"), F.countDistinct("transaction_id").alias("unique_ids"), F.sum("is_fraud").alias("fraud_rows"), F.avg("is_fraud").alias("fraud_rate"), F.min("transaction_amount").alias("min_amount")).first()
assert summary["rows"] == n and summary["unique_ids"] == n
assert summary["min_amount"] > 0
assert 0 < summary["fraud_rows"] < n
print(summary.asDict())
display(transactions.groupBy("is_fraud").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Inject data quality defects in batch 003 only
# MAGIC Add 20 duplicates from batch 001, 20 duplicates from the current batch, and 30 separate malformed records (10 missing customer IDs, 10 negative amounts, 10 invalid timestamps). Base rows remain intact; batch 003 therefore contains 10,070 physical records. Bad rows have unique IDs except deliberate duplicates. Run batches in order for the cross-batch duplicate test.

# COMMAND ----------

output = transactions
expected = n
if batch_id == "003":
    old_duplicates = make_transactions(0, 20)
    current_duplicates = make_transactions(offset, 20)
    bad = make_transactions(100000, 30)
    bad = bad.withColumn("customer_id", F.when(F.col("transaction_id") < "TX000100010", F.lit(None).cast("string")).otherwise(F.col("customer_id")))\
        .withColumn("transaction_amount", F.when((F.col("transaction_id") >= "TX000100010") & (F.col("transaction_id") < "TX000100020"), F.lit(-99.0)).otherwise(F.col("transaction_amount")))\
        .withColumn("transaction_timestamp", F.when(F.col("transaction_id") >= "TX000100020", F.lit("invalid_timestamp")).otherwise(F.col("transaction_timestamp")))
    output = transactions.unionByName(old_duplicates).unionByName(current_duplicates).unionByName(bad)
    expected += 70
assert output.count() == expected
print(f"Expected physical output rows: {expected:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Publish the selected batch to the external volume
# MAGIC Four JSON part files are sufficient for this small demo (actual part count may vary by runtime). Keep previously published files immutable for Auto Loader. Do not run ingestion concurrently with this demonstration write.

# COMMAND ----------

write_once(output, batch_path, 4)
display(dbutils.fs.ls(batch_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Read back and verify persisted data
# MAGIC Read JSON from the selected batch only, using the explicit schema. This is a batch read for validation, not Auto Loader.

# COMMAND ----------

persisted = spark.read.schema(output.schema).json(batch_path)
actual = persisted.count()
assert actual == expected, f"Expected {expected}, got {actual}"
# Compare full row multisets to detect a stale output or changed generator, including duplicates.
assert persisted.exceptAll(output).limit(1).count() == 0
assert output.exceptAll(persisted).limit(1).count() == 0
print(f"PASS: batch {batch_id}, {actual:,} persisted rows match generated data")
display(persisted.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Next steps
# MAGIC - Batch 001: run Notebook 03 to ingest 60,000 transactions into Bronze Delta.
# MAGIC - Batch 002: return here, change batch_id to 002, run from the parameter-reading cell onward, then rerun Bronze using the same checkpoint. Expected cumulative Bronze rows: 90,000.
# MAGIC - Batch 003: repeat for 003. Expected cumulative Bronze rows: 100,070 (before deduplication and quarantine).
# MAGIC - Customers and merchants are static reference datasets. Silver will use them for validation and enrichment.
# MAGIC - No cloud credentials or bucket names are embedded in this notebook.
