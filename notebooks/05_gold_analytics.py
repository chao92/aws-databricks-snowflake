# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Gold analytics and feature engineering
# MAGIC Run after 04 on Serverless. Build business aggregates and a transaction-grain ML dataset from a pinned Silver Delta snapshot. Gold is deliberately rebuilt in full for this small demo; do not run concurrent writers. All monetary fields are USD.

# COMMAND ----------
from pyspark.sql import functions as F, Window
spark.conf.set('spark.sql.session.timeZone', 'UTC')
source = 'fraud_platform.silver.transactions_clean'
audit = 'fraud_platform.silver.pipeline_audit'
ns = 'fraud_platform.gold'
features_table = ns + '.fraud_features'
daily_table = ns + '.daily_fraud_metrics'
merchant_table = ns + '.merchant_fraud_metrics'
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {ns}')
version = int(spark.sql(f'DESCRIBE HISTORY {source} LIMIT 1').first()['version'])
clean = spark.sql(f'SELECT * FROM {source} VERSION AS OF {version}')
n = clean.count()
expected = spark.table(audit).agg(F.sum('clean_rows').alias('n')).first()['n']
assert n == expected and n > 0
assert clean.select('transaction_id').distinct().count() == n
assert clean.filter(F.col('transaction_timestamp').isNull() | F.col('customer_id').isNull() | F.col('merchant_id').isNull() | F.col('is_fraud').isNull() | ~F.col('is_fraud').isin(0,1) | F.col('transaction_amount').isNull() | F.isnan('transaction_amount') | (F.col('transaction_amount') <= 0) | (F.col('currency') != 'USD') | F.col('currency').isNull()).count() == 0
print(f'Silver version={version}; rows={n:,}')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Daily business metrics
# MAGIC Group by event date (UTC), not ingestion date. Fraud rate is the mean of a binary label; fraud amount is labeled transaction volume, not actual financial loss. These retrospective metrics must NOT be joined into training features.

# COMMAND ----------
def metrics(df, keys):
    return (df.groupBy(*keys).agg(
        F.count('*').alias('transaction_count'),
        F.sum(F.col('transaction_amount').cast('decimal(20,2)')).alias('total_amount_usd'),
        F.sum('is_fraud').alias('fraud_count'),
        F.sum(F.when(F.col('is_fraud') == 1, F.col('transaction_amount').cast('decimal(20,2)')).otherwise(F.lit(0).cast('decimal(20,2)'))).alias('fraud_amount_usd'))
        .withColumn('fraud_rate', F.col('fraud_count') / F.col('transaction_count'))
        .withColumn('silver_version', F.lit(version)))
daily = metrics(clean.withColumn('transaction_date', F.to_date('transaction_timestamp')), ['transaction_date'])
display(daily.orderBy('transaction_date'))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Merchant-level business metrics
# MAGIC One row per merchant observed in the selected snapshot. A merchant's historical fraud rate here uses all labels in the snapshot; it is for reporting only.

# COMMAND ----------
merchant_metrics = metrics(clean, ['merchant_id','merchant_category','merchant_risk_level'])
display(merchant_metrics.orderBy(F.desc('fraud_count')).limit(20))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Point-in-time historical features
# MAGIC Use event-time windows with an exclusive upper bound of one microsecond before the current event. This excludes the current transaction, future transactions and simultaneous events. The demo assumes all earlier events and static dimension attributes were available at scoring time; it does not reconstruct late-arrival availability or historical dimension versions. No fraud labels are used in feature expressions.

# COMMAND ----------
base = clean.withColumn('_event_us', F.expr('unix_micros(transaction_timestamp)'))
H = 3600 * 1000000
D = 24 * H
w1 = Window.partitionBy('customer_id').orderBy('_event_us').rangeBetween(-H, -1)
w24 = Window.partitionBy('customer_id').orderBy('_event_us').rangeBetween(-D, -1)
wm24 = Window.partitionBy('merchant_id').orderBy('_event_us').rangeBetween(-D, -1)
wd24 = Window.partitionBy('device_id').orderBy('_event_us').rangeBetween(-D, -1)
wall = Window.partitionBy('customer_id').orderBy('_event_us').rangeBetween(Window.unboundedPreceding, -1)
features = (base
    .withColumn('customer_txn_count_1h', F.count('*').over(w1))
    .withColumn('customer_txn_count_24h', F.count('*').over(w24))
    .withColumn('customer_amount_sum_24h', F.coalesce(F.sum('transaction_amount').over(w24), F.lit(0.0)))
    .withColumn('customer_amount_avg_24h', F.coalesce(F.avg('transaction_amount').over(w24), F.lit(0.0)))
    .withColumn('merchant_txn_count_24h', F.count('*').over(wm24))
    .withColumn('device_txn_count_24h', F.count('*').over(wd24))
    .withColumn('_previous_event_us', F.max('_event_us').over(wall))
    .withColumn('has_prior_customer_txn', F.col('_previous_event_us').isNotNull().cast('int'))
    .withColumn('seconds_since_prior_customer_txn', F.coalesce((F.col('_event_us')-F.col('_previous_event_us'))/1000000.0, F.lit(-1.0)))
    .withColumn('amount_to_customer_avg_24h', F.when(F.col('customer_amount_avg_24h') > 0, F.col('transaction_amount')/F.col('customer_amount_avg_24h')).otherwise(F.lit(0.0)))
    .withColumn('transaction_hour', F.hour('transaction_timestamp'))
    .withColumn('transaction_day_of_week', F.dayofweek('transaction_timestamp'))
    .withColumn('is_card_not_present', (F.col('transaction_type') == 'card_not_present').cast('int'))
    .withColumn('merchant_risk_score', F.when(F.col('merchant_risk_level') == 'high', 2).when(F.col('merchant_risk_level') == 'medium', 1).otherwise(0))
)
feature_cols = ['transaction_amount','customer_age','account_age_days','is_cross_border','is_card_not_present','merchant_risk_score','transaction_hour','transaction_day_of_week','customer_txn_count_1h','customer_txn_count_24h','customer_amount_sum_24h','customer_amount_avg_24h','merchant_txn_count_24h','device_txn_count_24h','has_prior_customer_txn','seconds_since_prior_customer_txn','amount_to_customer_avg_24h']
features = features.select('transaction_id','customer_id','merchant_id','transaction_timestamp','source_batch', *feature_cols, 'is_fraud').withColumn('silver_version',F.lit(version))
display(features.orderBy('transaction_timestamp','transaction_id').limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Leakage-aware chronological split
# MAGIC The generator produces immutable chronological batches. Train on 001, validate on 002, test on 003. The validation set selects thresholds and hyperparameters; reserve test for final evaluation. Earlier validation/test events may contribute unlabeled history to later events, as in sequential scoring. Do not use IDs, source batch, snapshot version or label as features.

# COMMAND ----------
features = features.withColumn('dataset_split', F.when(F.col('source_batch') == '001','train').when(F.col('source_batch') == '002','validation').when(F.col('source_batch') == '003','test'))
split_summary = features.groupBy('dataset_split').agg(F.count('*').alias('rows'),F.sum('is_fraud').alias('fraud_rows'),F.avg('is_fraud').alias('fraud_rate'),F.min('transaction_timestamp').alias('min_time'),F.max('transaction_timestamp').alias('max_time'))
rows = {r.dataset_split:r for r in split_summary.collect()}
assert set(rows) == {'train','validation','test'}, 'Generate and process all three batches before training.'
assert rows['train'].max_time < rows['validation'].min_time and rows['validation'].max_time < rows['test'].min_time
for name,r in rows.items():
    assert 0 < r.fraud_rows < r.rows, f'Both classes required: {name}'
assert {k:r.rows for k,r in rows.items()} == {'train':60000,'validation':30000,'test':10000}
display(split_summary)
print('Explicit model feature allowlist:', feature_cols)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Validate historical features before publishing
# MAGIC Independent tiny fixture tests inclusive lower boundary, exclusive current/future boundary, simultaneous events and cold start. Then validate real feature counts, nulls and ranges.

# COMMAND ----------
fixture = spark.createDataFrame([('a',0),('a',H),('a',H),('a',H+1),('b',H)], 'customer_id STRING, _event_us LONG')
fixture_counts = fixture.withColumn('cnt',F.count('*').over(w1)).orderBy('customer_id','_event_us').collect()
assert [r.cnt for r in fixture_counts] == [0,1,1,2,0]
assert features.count() == n and features.select('transaction_id').distinct().count() == n
invalid = F.lit(False)
for name in feature_cols:
    x = F.col(name)
    invalid = invalid | x.isNull() | F.isnan(x.cast('double')) | (F.abs(x.cast('double')) == float('inf'))
invalid = invalid | (F.col('customer_txn_count_1h') > F.col('customer_txn_count_24h')) | (F.col('customer_txn_count_24h') < 0) | (F.col('customer_amount_sum_24h') < 0) | ((F.col('has_prior_customer_txn') == 0) & (F.col('seconds_since_prior_customer_txn') != -1)) | ((F.col('has_prior_customer_txn') == 1) & (F.col('seconds_since_prior_customer_txn') <= 0))
assert features.filter(invalid).limit(1).count() == 0
print('PASS: window fixture, feature uniqueness, nulls and ranges')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Publish managed Gold Delta tables
# MAGIC Use full snapshot overwrite, not append: historical aggregates and windows may change when late events arrive. Each table write is atomic individually, not across all three tables. A rerun on the same Silver version produces equivalent data (not necessarily the same Delta version).

# COMMAND ----------
for df, table in [(daily,daily_table),(merchant_metrics,merchant_table),(features,features_table)]:
    df.write.format('delta').mode('overwrite').saveAsTable(table)
    print('Published:',table)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Reconcile published tables
# MAGIC Compare independently aggregated totals to the Silver snapshot. Compare both directions of the persisted features using multiset difference for this small dataset.

# COMMAND ----------
truth = clean.agg(F.count('*').alias('n'),F.sum('is_fraud').alias('f'),F.sum(F.col('transaction_amount').cast('decimal(20,2)')).alias('a')).first()
for table in [daily_table,merchant_table]:
    result = spark.table(table).agg(F.sum('transaction_count').alias('n'),F.sum('fraud_count').alias('f'),F.sum('total_amount_usd').alias('a'),F.min('silver_version').alias('lo'),F.max('silver_version').alias('hi')).first()
    assert (result.n,result.f,result.a) == (truth.n,truth.f,truth.a)
    assert result.lo == result.hi == version
saved = spark.table(features_table).select(*features.columns)
assert saved.exceptAll(features).limit(1).count() == 0
assert features.exceptAll(saved).limit(1).count() == 0
print(f'PASS: Gold reconciliation, {n:,} feature rows, Silver version {version}')
feature_version = spark.sql(f'DESCRIBE HISTORY {features_table} LIMIT 1').first()['version']
print('Record Gold feature table version for Notebook 07:',feature_version)
display(spark.sql(f'DESCRIBE HISTORY {features_table} LIMIT 5'))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Next steps
# MAGIC Gold tables: daily_fraud_metrics, merchant_fraud_metrics, fraud_features. Use the explicit numeric feature allowlist in Section 4 and dataset_split in Notebook 07. Fit preprocessing and class weights using train only. Record the Gold Delta version in MLflow. This synthetic dataset tests engineering correctness, not real-world fraud performance. No online feature store or incremental Gold refresh is implemented here.
