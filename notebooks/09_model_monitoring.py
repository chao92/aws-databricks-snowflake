# Databricks notebook source
# MAGIC %md
# MAGIC # 09 — Fraud model monitoring
# MAGIC Offline monitoring of the held-out predictions from 08. Reference = training split; observation = test split of the pinned Gold snapshot. This is a monitoring demonstration, not evidence of live drift. No automatic retraining or model promotion.

# COMMAND ----------
# MAGIC %pip install 'mlflow>=3,<4' 'xgboost>=2.1,<4' 'scikit-learn>=1.5,<2'

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Select registered model version
# MAGIC Run this cell first; edit the Parameters panel if 07 registered a version other than 1.

# COMMAND ----------
dbutils.widgets.text('model_version','1','Registered model version')

# COMMAND ----------
import json
import math
import numpy as np
import pandas as pd
import mlflow
import mlflow.xgboost
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from sklearn.metrics import (average_precision_score, roc_auc_score, precision_score,
                             recall_score, f1_score, confusion_matrix)
from uuid import uuid4

mlflow.set_tracking_uri('databricks')
mlflow.set_registry_uri('databricks-uc')
client = MlflowClient()
model_name = 'fraud_platform.ml.fraud_xgboost'
source = 'fraud_platform.gold.fraud_features'
predictions = 'fraud_platform.ml.fraud_predictions'
drift_table = 'fraud_platform.ml.feature_drift_metrics'
monitor_table = 'fraud_platform.ml.model_monitoring'
version = dbutils.widgets.get('model_version').strip()
assert version.isdigit() and int(version)>0
mv = client.get_model_version(model_name,version)
assert mv.status == 'READY'
run_id = mv.tags['training_run_id']
with open(mlflow.artifacts.download_artifacts(run_id=run_id,artifact_path='scoring_contract.json'),encoding='utf-8') as f:
    contract = json.load(f)
features = contract['features']
gold_version = int(contract['gold_version'])
threshold = float(contract['threshold'])
assert len(features)==17 and len(set(features))==17
assert contract['feature_dtype']=='float64' and contract['score_method']=='predict_proba[:,1]'
assert math.isclose(threshold,float(mv.tags['decision_threshold']),rel_tol=1e-12,abs_tol=1e-12)
assert gold_version==int(mv.tags['gold_version'])
assert not set(features)&{'is_fraud','transaction_id','dataset_split','source_batch','transaction_timestamp','silver_version'}
model = mlflow.xgboost.load_model(f'models:/{model_name}/{version}')
assert list(model.get_booster().feature_names)==features
print('Model version:',version,'Gold snapshot:',gold_version,'Threshold:',threshold)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Build reference and observation datasets
# MAGIC Pin the same Gold snapshot as 07/08. Join only the exact model/version/snapshot predictions. Training scores are computed in-sample for a score-distribution reference, not for unbiased performance estimation.

# COMMAND ----------
snapshot = spark.sql(f'SELECT * FROM {source} VERSION AS OF {gold_version}')
train = snapshot.filter(F.col('dataset_split')=='train').select('transaction_id',*features,'is_fraud')
test = snapshot.filter(F.col('dataset_split')=='test').select('transaction_id',*features,'is_fraud')
pred = (spark.table(predictions).filter((F.col('model_name')==model_name)&(F.col('model_version')==int(version))&(F.col('gold_version')==gold_version)&(F.col('dataset_split')=='test'))
        .select('transaction_id','fraud_score','predicted_fraud','decision_threshold','training_run_id'))
assert train.count()==60000 and test.count()==10000
assert pred.count()==10000 and pred.select('transaction_id').distinct().count()==10000, 'Run 08 for this model version first.'
assert test.select('transaction_id').distinct().count()==10000
assert pred.filter(F.col('training_run_id').isNull() | (F.col('training_run_id')!=run_id) | F.col('decision_threshold').isNull() | (F.abs(F.col('decision_threshold')-threshold)>1e-12)).count()==0
reference = train.toPandas()
observed = test.join(pred,'transaction_id','inner').toPandas()
assert len(reference)==60000 and len(observed)==10000
assert set(reference.is_fraud.unique())=={0,1} and set(observed.is_fraud.unique())=={0,1}
X_ref = reference[features].astype('float64')
X_obs = observed[features].astype('float64')
assert np.isfinite(X_ref.to_numpy()).all() and np.isfinite(X_obs.to_numpy()).all()
ref_score = model.predict_proba(X_ref)[:,1].astype(float)
obs_score = observed.fraud_score.to_numpy(dtype=float)
assert np.isfinite(ref_score).all() and np.isfinite(obs_score).all()
assert ((ref_score>=0)&(ref_score<=1)).all() and ((obs_score>=0)&(obs_score<=1)).all()
assert np.array_equal(observed.predicted_fraud.to_numpy(),(obs_score>=threshold).astype(int))
print('Reference:',len(reference),'Observation:',len(observed))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Population Stability Index (PSI)
# MAGIC PSI = sum((q-p)*ln(q/p)), where p is the reference bin proportion and q the observed proportion. Fit bins on reference only. Use exact categories for low-cardinality numeric features (plus an unseen category), otherwise reference deciles with infinite outer boundaries. Add 0.5 pseudocount per bin and normalize to avoid log(0). Thresholds 0.10 and 0.25 are demo heuristics, not universal statistical tests.

# COMMAND ----------
def psi_details(ref, obs, bins=10):
    ref,obs = np.asarray(ref,dtype=float),np.asarray(obs,dtype=float)
    assert len(ref)>0 and len(obs)>0 and np.isfinite(ref).all() and np.isfinite(obs).all()
    values = np.unique(ref)
    if len(values)<=bins:
        labels = [str(v) for v in values]+['unseen']
        a = np.array([(ref==v).sum() for v in values]+[0],dtype=float)
        b = np.array([(obs==v).sum() for v in values]+[(~np.isin(obs,values)).sum()],dtype=float)
    else:
        cuts = np.unique(np.quantile(ref,np.linspace(0,1,bins+1)[1:-1]))
        edges = np.r_[-np.inf,cuts,np.inf]
        a = np.histogram(ref,bins=edges)[0].astype(float)
        b = np.histogram(obs,bins=edges)[0].astype(float)
        labels = [f'[{lo:.6g}, {hi:.6g})' for lo,hi in zip(edges[:-1],edges[1:])]
    assert a.sum()==len(ref) and b.sum()==len(obs)
    p=(a+0.5)/(a.sum()+0.5*len(a)); q=(b+0.5)/(b.sum()+0.5*len(b))
    contributions=(q-p)*np.log(q/p)
    return float(contributions.sum()),pd.DataFrame({'bin':labels,'reference_count':a.astype(int),'observed_count':b.astype(int),'reference_share':p,'observed_share':q,'psi_contribution':contributions})

def drift_status(psi):
    return 'HIGH' if psi>=0.25 else 'MODERATE' if psi>=0.10 else 'STABLE'

assert abs(psi_details([0,1,2],[0,1,2])[0])<1e-12
assert psi_details([0]*100,[1]*100)[0]>0.25
assert psi_details(np.arange(100),np.arange(100)+1000)[0]>0.25
print('PASS: PSI unit tests')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Feature drift and prediction drift
# MAGIC Score drift uses the same trained model for both periods. Compare means and bin distributions, not only PSI. Labels are not needed to calculate feature/score drift.

# COMMAND ----------
records=[]
bin_details={}
for name in features+['fraud_score']:
    a,b = (ref_score,obs_score) if name=='fraud_score' else (X_ref[name],X_obs[name])
    psi,detail = psi_details(a,b)
    records.append(dict(metric_name=name,metric_type='score' if name=='fraud_score' else 'feature',psi=psi,drift_status=drift_status(psi),reference_mean=float(np.mean(a)),observed_mean=float(np.mean(b)),reference_rows=len(a),observed_rows=len(b),bin_details_json=detail.to_json(orient='records')))
    bin_details[name]=detail
summary=pd.DataFrame(records).sort_values('psi',ascending=False)
display(summary.drop(columns='bin_details_json'))
display(bin_details['fraud_score'])
display(bin_details['transaction_amount'])

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Labeled performance and operational metrics
# MAGIC Here synthetic labels already exist. In production join matured labels by transaction ID, report label coverage and use only labeled observations for supervised metrics. Compare to validation metrics as a historical reference, not an independent drift test. Test metrics from 07 are replay parity checks only.

# COMMAND ----------
y=observed.is_fraud.to_numpy(dtype=int)
d=observed.predicted_fraud.to_numpy(dtype=int)
tn,fp,fn,tp=confusion_matrix(y,d,labels=[0,1]).ravel()
metrics=dict(ap=float(average_precision_score(y,obs_score)),roc_auc=float(roc_auc_score(y,obs_score)),precision=float(precision_score(y,d,zero_division=0)),recall=float(recall_score(y,d,zero_division=0)),f1=float(f1_score(y,d,zero_division=0)),prevalence=float(y.mean()),flag_rate=float(d.mean()),label_coverage=1.0)
logged=client.get_run(run_id).data.metrics
for k in ['ap','roc_auc','precision','recall','f1']:
    assert math.isclose(metrics[k],logged['test_'+k],rel_tol=1e-5,abs_tol=1e-6), f'08/07 parity mismatch: {k}'
validation_ap=float(logged['validation_ap'])
ap_relative_drop=(validation_ap-metrics['ap'])/max(validation_ap,1e-12)
display(pd.DataFrame([{'metric':k,'observed':v,'validation_reference':logged.get('validation_'+k)} for k,v in metrics.items()]))
print('Confusion matrix:',{'tn':int(tn),'fp':int(fp),'fn':int(fn),'tp':int(tp)})
print('PASS: offline performance parity')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Monitoring decision
# MAGIC Demo review policy: high feature/score PSI or relative AP drop >=20% triggers investigation. Moderate PSI triggers observation. Drift does not imply model failure; check data quality, sample size, label delay, seasonality and costs before deciding whether to retrain. Never promote a model from this notebook.

# COMMAND ----------
high_features=int(((summary.metric_type=='feature')&(summary.drift_status=='HIGH')).sum())
moderate_features=int(((summary.metric_type=='feature')&(summary.drift_status=='MODERATE')).sum())
score_psi=float(summary.loc[summary.metric_name=='fraud_score','psi'].iloc[0])
reasons=[]
if high_features: reasons.append('HIGH_FEATURE_PSI')
if score_psi>=0.25: reasons.append('HIGH_SCORE_PSI')
if ap_relative_drop>=0.20: reasons.append('AP_RELATIVE_DROP')
status='REVIEW' if reasons else 'WATCH' if moderate_features or score_psi>=0.10 else 'STABLE'
if status=='WATCH': reasons.append('MODERATE_DRIFT')
print('Monitoring status:',status,'Reasons:',reasons,'Relative AP drop:',ap_relative_drop)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Persist monitoring snapshots in Delta
# MAGIC Insert-only MERGE for sequential retry safety. One row per model/version/Gold snapshot/reference split/observed split/metric/policy version. New policy or new data should have a new key. These two tables do not form a cross-table atomic transaction; rerun after partial failure. No concurrent writers.

# COMMAND ----------
policy='psi_v1'
common={'model_name':model_name,'model_version':int(version),'gold_version':gold_version,'reference_split':'train','observed_split':'test','policy_version':policy}
key_cols=list(common)
drift_schema='model_name STRING, model_version LONG, gold_version LONG, reference_split STRING, observed_split STRING, policy_version STRING, metric_name STRING, metric_type STRING, psi DOUBLE, drift_status STRING, reference_mean DOUBLE, observed_mean DOUBLE, reference_rows LONG, observed_rows LONG, bin_details_json STRING'
monitor_schema='model_name STRING, model_version LONG, gold_version LONG, reference_split STRING, observed_split STRING, policy_version STRING, training_run_id STRING, decision_threshold DOUBLE, ap DOUBLE, roc_auc DOUBLE, precision DOUBLE, recall DOUBLE, f1 DOUBLE, prevalence DOUBLE, flag_rate DOUBLE, label_coverage DOUBLE, validation_ap DOUBLE, ap_relative_drop DOUBLE, score_psi DOUBLE, high_features LONG, moderate_features LONG, tn LONG, fp LONG, fn LONG, tp LONG, monitoring_status STRING, reasons_json STRING'
drift_rows=[{**common,**r} for r in records]
monitor_rows=[{**common,'training_run_id':run_id,'decision_threshold':threshold,**metrics,'validation_ap':validation_ap,'ap_relative_drop':float(ap_relative_drop),'score_psi':score_psi,'high_features':high_features,'moderate_features':moderate_features,'tn':int(tn),'fp':int(fp),'fn':int(fn),'tp':int(tp),'monitoring_status':status,'reasons_json':json.dumps(reasons)}]

def persist(rows,schema,table,keys):
    df=spark.createDataFrame(rows,schema).withColumn('monitored_at',F.current_timestamp())
    spark.sql(f'CREATE TABLE IF NOT EXISTS {table} ({schema}, monitored_at TIMESTAMP) USING DELTA')
    view='monitor_'+uuid4().hex
    df.createOrReplaceTempView(view)
    try:
        on=' AND '.join(f't.{k}=s.{k}' for k in keys)
        spark.sql(f'MERGE INTO {table} t USING {view} s ON {on} WHEN NOT MATCHED THEN INSERT *').collect()
    finally:
        spark.catalog.dropTempView(view)
    saved=spark.table(table).join(df.select(*keys),keys,'inner')
    assert saved.count()==len(rows) and saved.select(*keys).distinct().count()==len(rows)
    # Exclude timestamp; deterministic metrics must agree with prior committed rows.
    cols=[c for c in df.columns if c!='monitored_at']
    assert saved.select(*cols).exceptAll(df.select(*cols)).count()==0
    return saved

saved_drift=persist(drift_rows,drift_schema,drift_table,key_cols+['metric_name'])
saved_monitor=persist(monitor_rows,monitor_schema,monitor_table,key_cols)
assert saved_drift.count()==18 and saved_monitor.count()==1
# Repeat merges with identical keys to verify retry safety.
persist(drift_rows,drift_schema,drift_table,key_cols+['metric_name'])
persist(monitor_rows,monitor_schema,monitor_table,key_cols)
display(saved_monitor)
print('PASS: monitoring persistence and retry idempotency')
print('Drift table:',drift_table,'Monitoring table:',monitor_table)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Next steps
# MAGIC Schedule ingestion, transformation, inference and monitoring in Lakeflow Jobs after parameterizing future batches and snapshots. This lab compares historical train/test splits only. For live monitoring, collect an independent recent inference cohort, freeze reference bins, handle missing values explicitly, wait for label maturity and evaluate coverage. PSI thresholds and AP alerts are teaching heuristics. The current 100k-row bounded Pandas approach is not distributed monitoring. No automated retraining, endpoint or paid managed monitoring service is created.
