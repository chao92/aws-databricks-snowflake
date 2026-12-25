# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Silver transformation
# MAGIC Run 01–03 first. This notebook processes immutable Bronze business batches in order, validates and enriches transactions, quarantines bad rows and inserts unique transactions with Delta MERGE. Run cells sequentially on Serverless. Do not run concurrent writers or Bronze ingestion during this demo.

# COMMAND ----------
from pyspark.sql import functions as F, types as T, Window
from uuid import uuid4

spark.conf.set('spark.sql.session.timeZone', 'UTC')
ns = 'fraud_platform.silver'
bronze_table = 'fraud_platform.bronze.transactions_raw'
raw_path = '/Volumes/fraud_platform/bronze/raw_data/'
clean_table = ns + '.transactions_clean'
quarantine_table = ns + '.transactions_quarantine'
audit_table = ns + '.pipeline_audit'
customer_table = ns + '.customers'
merchant_table = ns + '.merchants'
expected = {'001': (60000, 60000, 0, 0), '002': (30000, 30000, 0, 0), '003': (10070, 10000, 30, 40)}
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {ns}')
bronze = spark.table(bronze_table)
batches = {r.source_batch: r['count'] for r in bronze.groupBy('source_batch').count().collect()}
assert batches and set(batches) == set(list(expected)[:len(batches)]), f'Unexpected batch sequence: {batches}'
assert all(n == expected[b][0] for b,n in batches.items()), f'Incomplete Bronze: {batches}'
print('Available Bronze batches:', batches)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Read and validate static dimensions
# MAGIC Use explicit schemas; fail fast on invalid reference data rather than silently dropping transactions. Dimensions are immutable in this demo (no slowly changing dimensions).

# COMMAND ----------
customers = spark.read.schema('customer_id STRING, customer_age INT, country STRING, account_age_days INT').json(raw_path + 'customers/')
merchants = spark.read.schema('merchant_id STRING, merchant_category STRING, country STRING, risk_level STRING').json(raw_path + 'merchants/')
for df, key, size, table in [(customers,'customer_id',5000,customer_table),(merchants,'merchant_id',500,merchant_table)]:
    assert df.count() == size and df.select(key).distinct().count() == size
    null_condition = F.lit(False)
    for col in df.columns:
        null_condition = null_condition | F.col(col).isNull()
    assert df.filter(null_condition).limit(1).count() == 0
    # Small static dimensions: overwrite is deliberate; never overwrite the raw files.
    df.write.format('delta').mode('overwrite').saveAsTable(table)
c = spark.table(customer_table).select('customer_id','customer_age',F.col('country').alias('customer_country'),'account_age_days')
m = spark.table(merchant_table).select('merchant_id','merchant_category',F.col('country').alias('merchant_country'),F.col('risk_level').alias('merchant_risk_level'))
display(c.limit(5))
display(m.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Create Silver targets and a batch processing ledger
# MAGIC The audit table is a logical batch checkpoint, NOT a Spark streaming checkpoint. Write its completion row last. Each target MERGE can be safely retried independently. One writer only; multi-table commits are not atomic.

# COMMAND ----------
spark.sql(f'''CREATE TABLE IF NOT EXISTS {clean_table} (
 transaction_id STRING, customer_id STRING, merchant_id STRING,
 transaction_timestamp TIMESTAMP, transaction_amount DOUBLE, currency STRING,
 transaction_type STRING, country STRING, device_id STRING, is_fraud INT,
 customer_age INT, customer_country STRING, account_age_days INT,
 merchant_category STRING, merchant_country STRING, merchant_risk_level STRING,
 is_cross_border INT, source_batch STRING, source_file STRING,
 source_file_modification_time TIMESTAMP, ingestion_timestamp TIMESTAMP
) USING DELTA''')
spark.sql(f'''CREATE TABLE IF NOT EXISTS {quarantine_table} (
 quarantine_id STRING, transaction_id STRING, source_batch STRING,
 source_file STRING, raw_payload STRING, error_reasons ARRAY<STRING>, occurrence_count BIGINT
) USING DELTA''')
spark.sql(f'''CREATE TABLE IF NOT EXISTS {audit_table} (
 source_batch STRING, input_rows BIGINT, clean_rows BIGINT,
 quarantine_rows BIGINT, duplicate_rows BIGINT, completed_at TIMESTAMP
) USING DELTA''')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Define data quality rules and reference joins
# MAGIC Preserve raw payload for rejected rows. TRY_CAST returns NULL for malformed timestamps. Left joins retain orphan records so they can be quarantined. Each record may have multiple error reasons.

# COMMAND ----------
def classify(batch):
    source = spark.table(bronze_table).filter(F.col('source_batch') == batch)
    payload_cols = sorted(source.columns)
    source = source.withColumn('raw_payload', F.to_json(F.struct(*[F.col(x) for x in payload_cols]), options={'ignoreNullFields':'false'}))
    joined = (source.withColumn('parsed_timestamp', F.expr('try_cast(transaction_timestamp AS TIMESTAMP)'))
              .join(F.broadcast(c), 'customer_id', 'left').join(F.broadcast(m), 'merchant_id', 'left'))
    rules = [
        ('MISSING_TRANSACTION_ID', F.col('transaction_id').isNull() | (F.trim('transaction_id') == '')),
        ('MISSING_CUSTOMER_ID', F.col('customer_id').isNull() | (F.trim('customer_id') == '')),
        ('UNKNOWN_CUSTOMER', F.col('customer_id').isNotNull() & F.col('customer_age').isNull()),
        ('MISSING_OR_UNKNOWN_MERCHANT', F.col('merchant_category').isNull()),
        ('INVALID_AMOUNT', F.col('transaction_amount').isNull() | F.isnan('transaction_amount') | (F.abs(F.col('transaction_amount')) == float('inf')) | (F.col('transaction_amount') <= 0)),
        ('INVALID_TIMESTAMP', F.col('parsed_timestamp').isNull()),
        ('INVALID_LABEL', F.col('is_fraud').isNull() | ~F.col('is_fraud').isin(0,1)),
        ('INVALID_CURRENCY', F.col('currency').isNull() | (F.col('currency') != 'USD')),
        ('INVALID_TRANSACTION_TYPE', F.col('transaction_type').isNull() | ~F.col('transaction_type').isin('card_present','card_not_present')),
        ('INVALID_COUNTRY', F.col('country').isNull() | ~F.col('country').isin('US','CA','GB','DE','SG')),
        ('MISSING_DEVICE', F.col('device_id').isNull() | (F.trim('device_id') == '')),
        ('RESCUED_DATA', F.col('_rescued_data').isNotNull()),
        ('CORRUPT_JSON', F.col('_corrupt_record').isNotNull()),
    ]
    return joined.withColumn('error_reasons', F.filter(F.array(*[F.when(cond,F.lit(reason)) for reason,cond in rules]), lambda x: x.isNotNull()))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Process one batch with retry-safe MERGE
# MAGIC First valid occurrence wins. Within a batch, row_number chooses a deterministic representative; across batches, earlier batch wins. Conflicting payload updates are intentionally outside this demo's immutable transaction contract. A quarantine hash groups identical rejected physical records and preserves multiplicity. The audit ledger is written only after verification.

# COMMAND ----------
def merge_insert(df, table, key):
    # Unique view names avoid Spark Connect lazy-resolution issues.
    view = 'silver_src_' + uuid4().hex
    df.createOrReplaceTempView(view)
    try:
        spark.sql(f'''MERGE INTO {table} AS t USING {view} AS s
                      ON t.{key} = s.{key}
                      WHEN NOT MATCHED THEN INSERT *''').collect()
    finally:
        spark.catalog.dropTempView(view)


def process_batch(batch):
    classified = classify(batch)
    invalid = classified.filter(F.size('error_reasons') > 0)
    valid = classified.filter(F.size('error_reasons') == 0)
    input_rows = batches[batch]
    invalid_rows = invalid.count()
    valid_rows = valid.count()
    assert input_rows == invalid_rows + valid_rows
    # Preserve raw row identity and multiplicity for quarantine, without duplicate writes on retry.
    q = (invalid.withColumn('quarantine_id', F.sha2('raw_payload',256))
         .groupBy('quarantine_id','transaction_id','source_batch','source_file','raw_payload','error_reasons')
         .agg(F.count('*').alias('occurrence_count')))
    w = Window.partitionBy('transaction_id').orderBy('ingestion_timestamp','source_file','raw_payload')
    unique = valid.withColumn('_rn',F.row_number().over(w)).filter(F.col('_rn') == 1)
    # Retain only transactions not assigned to an EARLIER batch; same-batch rows remain eligible on retry.
    prior = spark.table(clean_table).filter(F.col('source_batch') < batch).select('transaction_id')
    eligible = unique.join(prior,'transaction_id','left_anti')
    selected = eligible.select(
        'transaction_id','customer_id','merchant_id',F.col('parsed_timestamp').alias('transaction_timestamp'),
        'transaction_amount','currency','transaction_type','country','device_id','is_fraud',
        'customer_age','customer_country','account_age_days','merchant_category','merchant_country','merchant_risk_level',
        (F.col('country') != F.col('customer_country')).cast('int').alias('is_cross_border'),
        'source_batch','source_file','source_file_modification_time','ingestion_timestamp')
    clean_rows = selected.count()
    duplicate_rows = valid_rows - clean_rows
    assert (input_rows,clean_rows,invalid_rows,duplicate_rows) == expected[batch], (batch,input_rows,clean_rows,invalid_rows,duplicate_rows)
    merge_insert(q,quarantine_table,'quarantine_id')
    merge_insert(selected,clean_table,'transaction_id')
    # Check persisted results before recording completion. Retry after either MERGE is safe.
    actual_clean = spark.table(clean_table).filter(F.col('source_batch') == batch).count()
    actual_q = spark.table(quarantine_table).filter(F.col('source_batch') == batch).agg(F.coalesce(F.sum('occurrence_count'),F.lit(0)).alias('n')).first()['n']
    assert actual_clean == clean_rows and actual_q == invalid_rows
    audit = spark.createDataFrame([(batch,input_rows,clean_rows,invalid_rows,duplicate_rows)], 'source_batch STRING,input_rows LONG,clean_rows LONG,quarantine_rows LONG,duplicate_rows LONG').withColumn('completed_at',F.current_timestamp())
    merge_insert(audit,audit_table,'source_batch')
    print(f'PASS batch {batch}: input={input_rows:,}, clean={clean_rows:,}, quarantine={invalid_rows:,}, duplicates={duplicate_rows:,}')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Run incremental transformation
# MAGIC Only uncommitted business batches are processed. Audit entries are immutable. If a target is lost or manually altered, stop and investigate rather than reset the ledger alone.

# COMMAND ----------
def run_pending():
    audit_rows = spark.table(audit_table).collect()
    done = {r.source_batch for r in audit_rows}
    assert len(done) == len(audit_rows) and done.issubset(batches)
    assert done == set(sorted(batches)[:len(done)]), 'Non-contiguous audit ledger'
    for r in audit_rows:
        b = r.source_batch
        assert (r.input_rows,r.clean_rows,r.quarantine_rows,r.duplicate_rows) == expected[b]
        assert spark.table(clean_table).filter(F.col('source_batch') == b).count() == r.clean_rows
        qn = spark.table(quarantine_table).filter(F.col('source_batch') == b).agg(F.coalesce(F.sum('occurrence_count'),F.lit(0)).alias('n')).first()['n']
        assert qn == r.quarantine_rows
    pending = sorted(set(batches) - done)
    print('Pending batches:', pending)
    for b in pending:
        process_batch(b)
    return len(pending)

run_pending()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Reconcile Bronze, Silver and quarantine
# MAGIC Physical Bronze rows = unique clean rows + quarantined physical rows + duplicate valid rows. Verify business key uniqueness and inspect rejection reasons.

# COMMAND ----------
def validate():
    audit = spark.table(audit_table)
    totals = audit.agg(*[F.sum(x).alias(x) for x in ['input_rows','clean_rows','quarantine_rows','duplicate_rows']]).first().asDict()
    clean = spark.table(clean_table)
    q = spark.table(quarantine_table)
    clean_n = clean.count()
    quarantine_n = q.agg(F.coalesce(F.sum('occurrence_count'),F.lit(0)).alias('n')).first()['n']
    assert clean_n == clean.select('transaction_id').distinct().count()
    assert totals['input_rows'] == sum(batches.values())
    assert totals['clean_rows'] == clean_n and totals['quarantine_rows'] == quarantine_n
    assert totals['input_rows'] == clean_n + quarantine_n + totals['duplicate_rows']
    print('PASS reconciliation:', totals)
    return totals

first_totals = validate()
display(spark.table(audit_table).orderBy('source_batch'))
display(spark.table(quarantine_table).withColumn('reason',F.explode('error_reasons')).groupBy('reason').agg(F.sum('occurrence_count').alias('physical_rows')))
display(spark.table(clean_table).limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Idempotency test and Delta history
# MAGIC Re-run the batch dispatcher without new Bronze input. It should process zero batches. This is a no-new-input retry test, not a simulated crash test.

# COMMAND ----------
assert run_pending() == 0
assert validate() == first_totals
print('PASS: repeated execution added no rows')
display(spark.sql(f'DESCRIBE HISTORY {clean_table}').limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Next steps
# MAGIC With all three batches: 100,070 Bronze physical rows = 100,000 clean + 30 quarantined + 40 duplicate rows. The audit ledger skips completed immutable business batches; this is not CDC or a general-purpose watermark. Static dimensions are refreshed on each full notebook run. For production, use a stable event identity, versioned dimensions, concurrency controls, and an orchestration/recovery protocol. Gold will use the clean table for business aggregates and leakage-aware features.
