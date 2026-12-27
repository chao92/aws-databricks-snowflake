# Databricks notebook source
# MAGIC %md
# MAGIC # 10 — Export curated data to Snowflake via AWS S3
# MAGIC Run on Serverless after the Databricks workflow succeeds. Create a separate external volume under the existing external location. Export immutable delivery snapshots, not Delta internals. No Snowflake credentials are needed here.

# COMMAND ----------
dbutils.widgets.text('s3_bucket', '', 'AWS S3 bucket name')

# COMMAND ----------
import re, json
from datetime import datetime, timezone
from uuid import uuid4
from pyspark.sql import functions as F
from pyspark.sql import types as T

bucket = dbutils.widgets.get('s3_bucket').strip()
assert re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket), 'Fill s3_bucket in Parameters and rerun.'
uri = f's3://{bucket}/snowflake_exchange/'
volume = 'fraud_platform.gold.snowflake_exchange'
root = '/Volumes/fraud_platform/gold/snowflake_exchange/'
spark.conf.set('spark.sql.session.timeZone', 'UTC')
# Use standard Parquet timestamp encoding where supported; alternatively serialize timestamps explicitly below.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Register an external volume (separate from raw_data)

# COMMAND ----------
spark.sql(f"CREATE EXTERNAL VOLUME IF NOT EXISTS {volume} LOCATION '{uri}' COMMENT 'Read-only exchange for Snowflake consumers'")
info = spark.sql(f'DESCRIBE VOLUME {volume}').first().asDict()
assert info.get('storage_location', '').rstrip('/') == uri.rstrip('/'), info
assert str(info.get('volume_type', '')).upper() == 'EXTERNAL', info
print('Exchange volume:', root)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Pin source Delta versions
# MAGIC Run while the upstream workflow is idle. Individual snapshots are immutable, but this is not a cross-table atomic snapshot.

# COMMAND ----------
sources = {
    'daily_fraud_metrics': 'fraud_platform.gold.daily_fraud_metrics',
    'merchant_fraud_metrics': 'fraud_platform.gold.merchant_fraud_metrics',
    'fraud_predictions': 'fraud_platform.ml.fraud_predictions',
    'feature_drift_metrics': 'fraud_platform.ml.feature_drift_metrics',
    'model_monitoring': 'fraud_platform.ml.model_monitoring',
}
versions = {name: int(spark.sql(f'DESCRIBE HISTORY {table} LIMIT 1').first()['version']) for name, table in sources.items()}
print(versions)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Publish an immutable delivery
# MAGIC Each execution creates a new delivery ID. Timestamps are exported as explicit UTC ISO strings for portability; Snowflake can convert them with TO_TIMESTAMP_NTZ. Dates and decimal amounts retain their Parquet types. JSON metadata remains string data. No files are overwritten or deleted. Do not consume a delivery until its root _READY.json exists.

# COMMAND ----------
delivery_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid4().hex[:8]
delivery_path = root + 'deliveries/' + delivery_id + '/'
manifest = []
for name, table in sources.items():
    version = versions[name]
    df = spark.sql(f'SELECT * FROM {table} VERSION AS OF {version}')
    assert not any(isinstance(f.dataType, (T.ArrayType, T.MapType, T.StructType)) for f in df.schema.fields), 'Unexpected nested schema'
    timestamp_columns = [f.name for f in df.schema.fields if isinstance(f.dataType, T.TimestampType)]
    for col in timestamp_columns:
        df = df.withColumn(col, F.date_format(F.col(col), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"))
    path = delivery_path + name + '/'
    count = df.count()
    assert count > 0, f'Empty source: {table}'
    # Unique path, single writer: append avoids unsupported errorifexists on Spark Connect.
    df.coalesce(1).write.mode('append').parquet(path)
    files = [f for f in dbutils.fs.ls(path) if f.name.endswith('.parquet')]
    assert files, f'No Parquet files: {path}'
    persisted = spark.read.parquet(path).select(*df.columns)
    assert persisted.count() == count, name
    assert persisted.exceptAll(df).limit(1).count() == 0, name
    assert df.exceptAll(persisted).limit(1).count() == 0, name
    manifest.append({'table': name, 'source_table': table, 'delta_version': version, 'rows': count, 'files': len(files), 'bytes': sum(f.size for f in files), 'path': name+'/', 'utc_timestamp_columns': timestamp_columns})
    print(f'PASS: {name} | rows={count:,} | version={version}')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Publish readiness marker only after all validations pass
# MAGIC If any prior step fails, rerun from Section 2 to create a new delivery. Never load incomplete deliveries. The marker is outside all table subdirectories.

# COMMAND ----------
assert len(manifest) == len(sources)
ready = {'delivery_id': delivery_id, 'tables': manifest}
assert dbutils.fs.put(delivery_path + '_READY.json', json.dumps(ready, indent=2), False)
print('PASS: Snowflake export reconciliation')
print('Delivery ID:', delivery_id)
print('S3 delivery:', uri + 'deliveries/' + delivery_id + '/')
display(spark.createDataFrame([(m['table'],m['delta_version'],m['rows'],m['files'],m['bytes']) for m in manifest], 'table_name STRING, delta_version LONG, row_count LONG, file_count LONG, size_bytes LONG'))
print(json.dumps(ready, indent=2))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Next steps in Snowflake
# MAGIC Create a restricted read-only IAM role and Snowflake storage integration. Create an external stage at snowflake_exchange/, then load only the selected delivery's table paths with COPY INTO. Do not scan all deliveries into one table: every delivery is a full snapshot. Keep the delivery ID and row counts for reconciliation. No automatic schedule is created by this notebook.
