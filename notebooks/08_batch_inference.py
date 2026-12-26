# Databricks notebook source
# MAGIC %md
# MAGIC # 08 — Batch inference from Unity Catalog
# MAGIC Run after 07. Score the held-out test split with an explicitly selected registered model version. No training, serving endpoint or automatic model promotion. This is an offline replay of historical transactions, not live fraud detection.

# COMMAND ----------
# MAGIC %pip install 'mlflow>=3,<4' 'xgboost>=2.1,<4' 'scikit-learn>=1.5,<2'

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Parameters
# MAGIC Select the version printed by 07 (usually 1 on first registration). Run this cell separately, then edit the Parameters panel if necessary. Keep test for the first run. `all` is an optional retrospective scoring demonstration, not an unbiased evaluation.

# COMMAND ----------
dbutils.widgets.text('model_version','1','Registered model version')
dbutils.widgets.dropdown('score_split','test',['test','all'],'Scoring scope')

# COMMAND ----------
import json
import math
import numpy as np
import pandas as pd
import mlflow
import mlflow.xgboost
import xgboost as xgb
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from sklearn.metrics import average_precision_score, roc_auc_score, precision_score, recall_score, f1_score

mlflow.set_tracking_uri('databricks')
mlflow.set_registry_uri('databricks-uc')
mlflow.autolog(disable=True)
model_name = 'fraud_platform.ml.fraud_xgboost'
source = 'fraud_platform.gold.fraud_features'
target = 'fraud_platform.ml.fraud_predictions'
version = dbutils.widgets.get('model_version').strip()
scope = dbutils.widgets.get('score_split')
assert version.isdigit() and int(version)>0
assert scope in ('test','all')
model_uri = f'models:/{model_name}/{version}'
client = MlflowClient()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Retrieve the scoring contract from the training run
# MAGIC The model version identifies the artifact; the training run stores the exact feature order and validation-selected threshold. Fail closed if the metadata is missing or inconsistent.

# COMMAND ----------
mv = client.get_model_version(model_name,version)
assert mv.status == 'READY', f'Model status: {mv.status}'
run_id = mv.tags['training_run_id']
contract_path = mlflow.artifacts.download_artifacts(run_id=run_id,artifact_path='scoring_contract.json')
with open(contract_path,encoding='utf-8') as f:
    contract = json.load(f)
feature_cols = contract['features']
threshold = float(contract['threshold'])
training_gold_version = int(contract['gold_version'])
assert len(feature_cols)==17 and len(set(feature_cols))==17
assert contract['feature_dtype']=='float64' and contract['score_method']=='predict_proba[:,1]'
assert math.isfinite(threshold) and 0<=threshold<=1
assert math.isclose(threshold,float(mv.tags['decision_threshold']),rel_tol=1e-12,abs_tol=1e-12)
assert training_gold_version==int(mv.tags['gold_version'])
assert not set(feature_cols)&{'is_fraud','transaction_id','dataset_split','source_batch','transaction_timestamp','silver_version'}
model = mlflow.xgboost.load_model(model_uri)
assert list(model.get_booster().feature_names)==feature_cols
print('Model:',model_uri,'Training run:',run_id,'Threshold:',threshold)
print('Libraries:',mlflow.__version__,xgb.__version__)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Pin input data and select unscored transactions
# MAGIC Use the training Gold snapshot for repeatable offline replay. A prediction is uniquely identified by transaction ID, model name, model version and Gold snapshot version. A new feature snapshot deliberately permits a new prediction. Do not overwrite prior scores.

# COMMAND ----------
gold_version = training_gold_version
snapshot = spark.sql(f'SELECT * FROM {source} VERSION AS OF {gold_version}')
keys = ['transaction_id','model_name','model_version','gold_version']
base = snapshot if scope=='all' else snapshot.filter(F.col('dataset_split')=='test')
base = base.select('transaction_id','transaction_timestamp','dataset_split','source_batch','silver_version',*feature_cols)
base = (base.withColumn('model_name',F.lit(model_name)).withColumn('model_version',F.lit(int(version)).cast('long')).withColumn('gold_version',F.lit(gold_version).cast('long')))
input_count = base.count()
assert 0<input_count<=100000, 'Bounded demo only; use distributed inference for larger inputs.'
assert base.select(*keys).distinct().count()==input_count
spark.sql(f'''CREATE TABLE IF NOT EXISTS {target} (
 transaction_id STRING, transaction_timestamp TIMESTAMP, dataset_split STRING,
 source_batch STRING, silver_version BIGINT, model_name STRING, model_version BIGINT,
 gold_version BIGINT, training_run_id STRING, fraud_score DOUBLE,
 decision_threshold DOUBLE, predicted_fraud INT, scored_at TIMESTAMP
) USING DELTA''')

def pending_rows():
    return base.join(spark.table(target).select(*keys),keys,'left_anti')

pending = pending_rows()
print('Selected:',input_count,'Pending:',pending.count())

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Score using native XGBoost
# MAGIC Collect only pending rows from this small demo. Use predict_proba rather than the model's default class prediction. The weighted model score is not necessarily calibrated. No labels are supplied to the model.

# COMMAND ----------
from uuid import uuid4

def score_pending():
    todo = pending_rows()
    n = todo.count()
    if n==0:
        print('SKIP: no unscored transactions')
        return 0
    assert n<=100000
    pdf = todo.select('transaction_id',*feature_cols).orderBy('transaction_id').toPandas()
    X = pdf[feature_cols].astype('float64')
    assert np.isfinite(X.to_numpy()).all()
    scores = model.predict_proba(X)[:,1].astype(float)
    assert np.isfinite(scores).all() and ((scores>=0)&(scores<=1)).all()
    decisions = (scores>=threshold).astype(int)
    result = spark.createDataFrame([(str(t),float(p),int(y)) for t,p,y in zip(pdf.transaction_id,scores,decisions)],'transaction_id STRING, fraud_score DOUBLE, predicted_fraud INT')
    enriched = (todo.select('transaction_id','transaction_timestamp','dataset_split','source_batch','silver_version',*keys[1:])
                .join(result,'transaction_id')
                .withColumn('training_run_id',F.lit(run_id))
                .withColumn('decision_threshold',F.lit(threshold))
                .withColumn('scored_at',F.current_timestamp()))
    assert enriched.count()==n
    view = 'predictions_'+uuid4().hex
    enriched.createOrReplaceTempView(view)
    try:
        spark.sql(f'''MERGE INTO {target} t USING {view} s
          ON t.transaction_id=s.transaction_id AND t.model_name=s.model_name
          AND t.model_version=s.model_version AND t.gold_version=s.gold_version
          WHEN NOT MATCHED THEN INSERT *''').collect()
    finally:
        spark.catalog.dropTempView(view)
    assert pending_rows().count()==0
    print('Scored and merged:',n)
    return n

added = score_pending()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Verify persisted predictions and retry safety
# MAGIC Join to the selected input keys so predictions from other versions/splits do not contaminate validation. Test sequential retries, not concurrent writers.

# COMMAND ----------
selected = spark.table(target).join(base.select(*keys),keys,'inner')
assert selected.count()==input_count
assert selected.select(*keys).distinct().count()==input_count
assert selected.filter(F.col('fraud_score').isNull() | F.isnan('fraud_score') | ~F.col('fraud_score').between(0,1) | (F.col('predicted_fraud') != (F.col('fraud_score')>=F.col('decision_threshold')).cast('int'))).count()==0
assert score_pending()==0
assert spark.table(target).join(base.select(*keys),keys,'inner').count()==input_count
print('PASS: prediction reconciliation and retry idempotency')
display(selected.groupBy('dataset_split').agg(F.count('*').alias('scored_rows'),F.sum('predicted_fraud').alias('flagged_rows'),F.avg('predicted_fraud').alias('flag_rate'),F.avg('fraud_score').alias('mean_score')))
display(selected.orderBy(F.desc('fraud_score')).limit(20))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Offline evaluation (test only)
# MAGIC Join labels after scoring. Never use these metrics to adjust the locked threshold. This is a replay of 07's holdout, not a new independent evaluation. Notebook 09 can use this prediction table and delayed labels to monitor performance.

# COMMAND ----------
labeled = (selected.filter(F.col('dataset_split')=='test').select('transaction_id','fraud_score','predicted_fraud')
           .join(snapshot.select('transaction_id','is_fraud'),'transaction_id').toPandas())
assert len(labeled)==10000
assert set(labeled.is_fraud.unique())=={0,1}
y,p,d = labeled.is_fraud,labeled.fraud_score,labeled.predicted_fraud
metrics = dict(ap=float(average_precision_score(y,p)),roc_auc=float(roc_auc_score(y,p)),precision=float(precision_score(y,d,zero_division=0)),recall=float(recall_score(y,d,zero_division=0)),f1=float(f1_score(y,d,zero_division=0)))
print('Offline test metrics:',metrics)
training_metrics = client.get_run(run_id).data.metrics
for k,v in metrics.items():
    if 'test_'+k in training_metrics:
        assert math.isclose(v,training_metrics['test_'+k],rel_tol=1e-5,abs_tol=1e-6), f'Prediction parity mismatch: {k}'
print('PASS: offline scoring validation')
print('Prediction table:',target,'Model URI:',model_uri,'Gold snapshot:',gold_version)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Next steps
# MAGIC 09 monitors feature/score drift and labeled performance. This notebook intentionally pins the historical Gold snapshot, does not deploy an endpoint, and does not automatically select the latest model. To score new transactions in production, parameterize a new Gold snapshot or batch, validate its feature contract, remove the fixed holdout assumptions, and use distributed scoring for larger datasets. Sequential MERGE is retry-safe for this demo, not a concurrency guarantee. Ensure dependency versions match 07 if loading differs.
