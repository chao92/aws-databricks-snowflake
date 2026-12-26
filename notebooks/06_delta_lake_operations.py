# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Delta Lake Operations Lab
# MAGIC Practice ACID commits, MERGE, Time Travel, RESTORE, OPTIMIZE and VACUUM safely. All mutations are restricted to a new, uniquely named sandbox table in `fraud_platform.gold`. Existing Bronze, Silver and Gold business tables are read-only in this notebook. Run cells in order on Serverless compute. A fresh full run creates a new lab table; optionally drop it at the end.

# COMMAND ----------
from uuid import uuid4
from pyspark.sql import functions as F

source = 'fraud_platform.gold.fraud_features'
lab = f'fraud_platform.gold.delta_ops_lab_{uuid4().hex[:12]}'
source_version = int(spark.sql(f'DESCRIBE HISTORY {source} LIMIT 1').first()['version'])
print('Read-only source:', source, 'version:', source_version)
print('Disposable lab:', lab)

def latest_version():
    return int(spark.sql(f'DESCRIBE HISTORY {lab} LIMIT 1').first()['version'])

def snapshot(version=None):
    suffix = '' if version is None else f' VERSION AS OF {int(version)}'
    return spark.sql(f'SELECT transaction_id, transaction_amount, is_fraud FROM {lab}{suffix}')

def same_rows(a, b):
    assert a.exceptAll(b).limit(1).count() == 0
    assert b.exceptAll(a).limit(1).count() == 0

def detail():
    return spark.sql(f'DESCRIBE DETAIL {lab}').first()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Create an independent managed Delta table
# MAGIC Copy a small deterministic sample from a pinned Gold snapshot. CTAS creates its own data, not a reference to the source files. Add a synthetic transaction in later cells only.

# COMMAND ----------
spark.sql(f'''CREATE TABLE {lab} USING DELTA AS
SELECT transaction_id, transaction_amount, is_fraud
FROM {source} VERSION AS OF {source_version}
ORDER BY transaction_id LIMIT 10000''').collect()
v_initial = latest_version()
initial = snapshot(v_initial)
assert initial.count() == 10000
assert initial.select('transaction_id').distinct().count() == 10000
original = initial.orderBy('transaction_id').first()
print('Initial version:', v_initial, 'example:', original)
display(spark.sql(f'DESCRIBE DETAIL {lab}'))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. UPDATE and DELETE: ACID commits
# MAGIC Each SQL command is a separate atomic Delta transaction, not one transaction spanning both commands. Old physical files may remain available for historical reads. Deletion vectors may also be used by the engine.

# COMMAND ----------
key = original.transaction_id
assert key.isalnum(), 'Expected generated alphanumeric transaction ID'
changed_amount = float(original.transaction_amount) + 100.0
spark.sql(f"UPDATE {lab} SET transaction_amount = {changed_amount} WHERE transaction_id = '{key}'").collect()
v_update = latest_version()
assert abs(snapshot(v_update).filter(F.col('transaction_id') == key).first().transaction_amount - changed_amount) < 1e-8
assert snapshot(v_update).count() == 10000
spark.sql(f"DELETE FROM {lab} WHERE transaction_id = '{key}'").collect()
v_delete = latest_version()
assert snapshot(v_delete).count() == 9999
assert snapshot(v_delete).filter(F.col('transaction_id') == key).count() == 0
print('UPDATE version:', v_update, 'DELETE version:', v_delete)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. MERGE / UPSERT
# MAGIC Update an existing ID and insert the deleted ID again. The source contains unique keys. Unlike Silver's insert-only MERGE, this exercise explicitly demonstrates both branches.

# COMMAND ----------
existing = snapshot(v_delete).orderBy('transaction_id').first()
assert existing.transaction_id.isalnum()
merge_source = spark.createDataFrame([
    (existing.transaction_id, float(existing.transaction_amount) + 50.0, int(existing.is_fraud)),
    (key, float(original.transaction_amount), int(original.is_fraud))
], 'transaction_id STRING, transaction_amount DOUBLE, is_fraud INT')
merge_source.createOrReplaceTempView('delta_ops_merge_source')
spark.sql(f'''MERGE INTO {lab} t USING delta_ops_merge_source s
ON t.transaction_id = s.transaction_id
WHEN MATCHED THEN UPDATE SET t.transaction_amount = s.transaction_amount, t.is_fraud = s.is_fraud
WHEN NOT MATCHED THEN INSERT (transaction_id, transaction_amount, is_fraud)
VALUES (s.transaction_id, s.transaction_amount, s.is_fraud)''').collect()
v_merge = latest_version()
assert snapshot(v_merge).count() == 10000
same_rows(snapshot(v_merge).join(merge_source.select('transaction_id'), 'transaction_id'), merge_source)
print('PASS: matched update and unmatched insert; version:', v_merge)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Time Travel and transaction history
# MAGIC A versioned read does not mutate the table. Capture actual commit versions rather than assume fixed version numbers (background maintenance may create additional commits).

# COMMAND ----------
for name, v in [('initial',v_initial),('update',v_update),('delete',v_delete),('merge',v_merge)]:
    print(name, 'version', v, 'rows', snapshot(v).count())
    display(snapshot(v).filter(F.col('transaction_id') == key))
display(spark.sql(f'DESCRIBE HISTORY {lab}').select('version','timestamp','operation','operationMetrics'))
assert abs(snapshot(v_initial).filter(F.col('transaction_id') == key).first().transaction_amount - float(original.transaction_amount)) < 1e-8
print('PASS: historical snapshot preserved')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. RESTORE
# MAGIC Restore writes a new commit; it does not erase later history or reset the version counter. Never restore a live pipeline table without understanding downstream consumers. Here only the isolated lab is restored.

# COMMAND ----------
display(spark.sql(f'RESTORE TABLE {lab} TO VERSION AS OF {v_initial}'))
v_restore = latest_version()
assert v_restore > v_merge
same_rows(snapshot(), snapshot(v_initial))
print('PASS: RESTORE reproduced original rows at new version', v_restore)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Small files and OPTIMIZE
# MAGIC Generate four small appends with distinct synthetic IDs. OPTIMIZE may compact files; automatic compaction and predictive optimization may already have done some work, so we do not assert a specific file count or performance improvement.

# COMMAND ----------
for i in range(4):
    spark.sql(f"INSERT INTO {lab} VALUES ('LAB_EXTRA_{i}', {100.0+i}, 0)").collect()
v_pre_optimize = latest_version()
assert snapshot(v_pre_optimize).count() == 10004
before = detail()
print('Before OPTIMIZE: files=',before.numFiles,'bytes=',before.sizeInBytes)
display(spark.sql(f'OPTIMIZE {lab}'))
after = detail()
print('After OPTIMIZE: files=',after.numFiles,'bytes=',after.sizeInBytes)
same_rows(snapshot(),snapshot(v_pre_optimize))
print('PASS: OPTIMIZE preserved logical rows')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. VACUUM (preview only)
# MAGIC VACUUM deletes eligible unreferenced files after the retention interval. DRY RUN previews candidates without deleting anything. Recently removed files are normally not eligible. Do not disable retention safety checks. Predictive optimization may run maintenance automatically on managed tables.

# COMMAND ----------
try:
    display(spark.sql(f'VACUUM {lab} DRY RUN'))
    print('VACUUM preview completed; no files deleted by this command.')
except Exception as exc:
    print('VACUUM preview unavailable on this compute or table:', str(exc))
    print('No destructive fallback attempted. Inspect permissions or use a supported SQL warehouse if needed.')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Final validation and optional cleanup
# MAGIC Inspect history and verify the original Gold snapshot is still readable. This lab does not alter any production-like table or its retention properties. Copy the history output for your project notes. Set cleanup to True only when you no longer need this lab table.

# COMMAND ----------
assert snapshot().count() == 10004
assert spark.sql(f'SELECT COUNT(*) AS n FROM {source} VERSION AS OF {source_version}').first().n == 100000
display(spark.sql(f'DESCRIBE HISTORY {lab}').select('version','timestamp','operation','operationMetrics'))
print('PASS: Delta operations lab; source snapshot still readable:', source_version)
print('Lab table:',lab)
cleanup = False
if cleanup:
    assert lab.startswith('fraud_platform.gold.delta_ops_lab_')
    spark.sql(f'DROP TABLE {lab}').collect()
    print('Dropped disposable lab:',lab)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Next: ML training
# MAGIC Notebook 07 reads `fraud_platform.gold.fraud_features`, not this disposable lab. Pin the feature table version, use the 17-feature allowlist, fit on train, tune on validation, and evaluate once on test. Log the dataset version, parameters, metrics and model with MLflow.
