# Databricks notebook source
# MAGIC %md
# MAGIC # 07 — XGBoost training and MLflow model registry
# MAGIC Run on Serverless after 05. This small synthetic dataset fits in driver memory; Spark prepares data, CPU XGBoost trains locally. No distributed training or serving endpoint is created.

# COMMAND ----------
# MAGIC %pip install 'mlflow>=3,<4' 'xgboost>=2.1,<4' 'scikit-learn>=1.5,<2' 'matplotlib>=3.8,<4'

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
import numpy as np
import pandas as pd
import sklearn
import xgboost as xgb
import mlflow
import mlflow.xgboost
import matplotlib.pyplot as plt
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from sklearn.metrics import (average_precision_score, roc_auc_score, precision_recall_curve, precision_score, recall_score, f1_score, confusion_matrix, roc_curve)
from pyspark.sql import functions as F

source = 'fraud_platform.gold.fraud_features'
model_name = 'fraud_platform.ml.fraud_xgboost'
feature_cols = ['transaction_amount','customer_age','account_age_days','is_cross_border','is_card_not_present','merchant_risk_score','transaction_hour','transaction_day_of_week','customer_txn_count_1h','customer_txn_count_24h','customer_amount_sum_24h','customer_amount_avg_24h','merchant_txn_count_24h','device_txn_count_24h','has_prior_customer_txn','seconds_since_prior_customer_txn','amount_to_customer_avg_24h']
seed = 42
mlflow.set_tracking_uri('databricks')
mlflow.set_registry_uri('databricks-uc')
mlflow.autolog(disable=True)
# Default to the notebook experiment; no workspace-specific path required.
spark.sql('CREATE SCHEMA IF NOT EXISTS fraud_platform.ml')
print('Versions:', mlflow.__version__, xgb.__version__, sklearn.__version__, pd.__version__)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Pin Gold snapshot and prepare chronological splits
# MAGIC Use an explicit allowlist. IDs, timestamps, batch identifiers, dataset split and label are not model inputs. Collect only the bounded training dataset, never an unbounded production table.

# COMMAND ----------
feature_version = int(spark.sql(f'DESCRIBE HISTORY {source} LIMIT 1').first()['version'])
gold = spark.sql(f'SELECT * FROM {source} VERSION AS OF {feature_version}')
assert gold.count() == 100000, 'Expected the completed three-batch demo.'
assert gold.select('transaction_id').distinct().count() == 100000
silver_versions = gold.select('silver_version').distinct().collect()
assert len(silver_versions) == 1
silver_version = int(silver_versions[0][0])
summary = gold.groupBy('dataset_split').agg(F.count('*').alias('n'),F.sum('is_fraud').alias('positives'),F.min('transaction_timestamp').alias('lo'),F.max('transaction_timestamp').alias('hi'))
rows = {r.dataset_split:r for r in summary.collect()}
assert {k:r.n for k,r in rows.items()} == {'train':60000,'validation':30000,'test':10000}
assert rows['train'].hi < rows['validation'].lo and rows['validation'].hi < rows['test'].lo
# Do not inspect test performance until model and threshold are locked.
def load_split(split):
    pdf = (gold.filter(F.col('dataset_split') == split).orderBy('transaction_timestamp','transaction_id')
           .select(*feature_cols,'is_fraud').toPandas())
    X = pdf[feature_cols].astype('float64')
    assert np.isfinite(X.to_numpy()).all()
    assert set(pdf.is_fraud.unique()) == {0,1}
    return X, pdf.is_fraud.astype('int32')
X_train,y_train = load_split('train')
X_val,y_val = load_split('validation')
print(f'Gold version={feature_version}; Silver version={silver_version}')
print('Train:',X_train.shape,'Validation:',X_val.shape)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Class imbalance and small hyperparameter search
# MAGIC Compute scale_pos_weight on train only. Compare unweighted and weighted candidates. Early stopping monitors validation AUCPR; selection uses sklearn average precision (AP), which is not identical to trapezoidal PR-AUC or XGBoost aucpr. Log each candidate as its own MLflow run.

# COMMAND ----------
weight = float((y_train == 0).sum() / (y_train == 1).sum())
print('Training negative/positive ratio:',weight)
configs = [
    {'max_depth':3,'learning_rate':0.05,'scale_pos_weight':1.0},
    {'max_depth':3,'learning_rate':0.05,'scale_pos_weight':weight},
    {'max_depth':5,'learning_rate':0.05,'scale_pos_weight':weight},
    {'max_depth':3,'learning_rate':0.1,'scale_pos_weight':float(np.sqrt(weight))},
]
common = dict(objective='binary:logistic',eval_metric='aucpr',tree_method='hist',n_estimators=400,early_stopping_rounds=25,subsample=0.9,colsample_bytree=0.9,random_state=seed,n_jobs=2)
results = []
models = []
for i,config in enumerate(configs):
    with mlflow.start_run(run_name=f'fraud_candidate_{i}') as run:
        candidate = xgb.XGBClassifier(**common,**config)
        candidate.fit(X_train,y_train,eval_set=[(X_val,y_val)],verbose=False)
        prob = candidate.predict_proba(X_val)[:,1]
        ap = float(average_precision_score(y_val,prob))
        auc = float(roc_auc_score(y_val,prob))
        mlflow.log_params({**common,**config,'gold_version':feature_version,'silver_version':silver_version,'feature_table':source})
        mlflow.log_metrics({'validation_ap':ap,'validation_roc_auc':auc,'best_iteration':candidate.best_iteration})
        results.append({'candidate':i,'validation_ap':ap,'validation_roc_auc':auc,'best_iteration':candidate.best_iteration,'run_id':run.info.run_id,**config})
        models.append(candidate)
leaderboard = pd.DataFrame(results).sort_values(['validation_ap','candidate'],ascending=[False,True])
display(leaderboard)
best_idx = int(leaderboard.iloc[0]['candidate'])
model = models[best_idx]

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Select decision threshold using validation only
# MAGIC For this demo maximize F1. Real fraud operations usually optimize expected loss or recall subject to review capacity / precision constraints. Weighted scores are not necessarily calibrated probabilities.

# COMMAND ----------
val_prob = model.predict_proba(X_val)[:,1]
precision,recall,thresholds = precision_recall_curve(y_val,val_prob)
f1 = np.divide(2*precision[:-1]*recall[:-1],precision[:-1]+recall[:-1],out=np.zeros_like(thresholds,dtype=float),where=(precision[:-1]+recall[:-1])>0)
threshold = float(thresholds[np.argmax(f1)])
def evaluate(y,p,t):
    pred = (p >= t).astype(int)
    tn,fp,fn,tp = confusion_matrix(y,pred,labels=[0,1]).ravel()
    return dict(ap=float(average_precision_score(y,p)),roc_auc=float(roc_auc_score(y,p)),precision=float(precision_score(y,pred,zero_division=0)),recall=float(recall_score(y,pred,zero_division=0)),f1=float(f1_score(y,pred,zero_division=0)),tn=int(tn),fp=int(fp),fn=int(fn),tp=int(tp),prevalence=float(y.mean()))
val_metrics = evaluate(y_val,val_prob,threshold)
print('Locked candidate:',best_idx,'threshold:',threshold)
print('Validation:',val_metrics)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Final holdout evaluation
# MAGIC The model and threshold are fixed before opening the test split. Do not tune based on test results. Repeated experiments using this test set for decisions would require a new holdout.

# COMMAND ----------
X_test,y_test = load_split('test')
test_prob = model.predict_proba(X_test)[:,1]
test_metrics = evaluate(y_test,test_prob,threshold)
display(pd.DataFrame([{'split':'validation',**val_metrics},{'split':'test',**test_metrics}]))
fig,axes = plt.subplots(1,2,figsize=(11,4))
p,r,_ = precision_recall_curve(y_test,test_prob)
axes[0].plot(r,p,label=f"AP={test_metrics['ap']:.3f}")
axes[0].axhline(y_test.mean(),linestyle='--',label='Prevalence baseline')
axes[0].set(xlabel='Recall',ylabel='Precision',title='Holdout PR curve'); axes[0].legend()
fpr,tpr,_ = roc_curve(y_test,test_prob)
axes[1].plot(fpr,tpr,label=f"AUC={test_metrics['roc_auc']:.3f}")
axes[1].plot([0,1],[0,1],'--'); axes[1].set(xlabel='False positive rate',ylabel='True positive rate',title='Holdout ROC'); axes[1].legend()
fig.tight_layout(); plt.show()
importance = pd.DataFrame({'feature':feature_cols,'importance':model.feature_importances_}).sort_values('importance',ascending=False)
display(importance)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Log final model and register in Unity Catalog
# MAGIC Log a native XGBoost classifier. Its native predict_proba returns scores; generic pyfunc predict may return hard labels. Notebook 08 should load the native XGBoost flavor and apply the separately logged threshold. No production alias is promoted automatically.

# COMMAND ----------
with mlflow.start_run(run_name='fraud_xgboost_final') as final_run:
    run_id = final_run.info.run_id
    mlflow.log_params({**common,**configs[best_idx],'gold_version':feature_version,'silver_version':silver_version,'feature_table':source,'decision_threshold':threshold,'selected_candidate':best_idx,'selection_metric':'validation_average_precision','threshold_policy':'maximize_validation_f1','train_rows':len(X_train),'validation_rows':len(X_val),'test_rows':len(X_test)})
    mlflow.log_metrics({f'validation_{k}':v for k,v in val_metrics.items()})
    mlflow.log_metrics({f'test_{k}':v for k,v in test_metrics.items()})
    mlflow.log_dict({'features':feature_cols,'threshold':threshold,'gold_version':feature_version,'silver_version':silver_version,'feature_dtype':'float64','candidate_run_id':results[best_idx]['run_id'],'score_method':'predict_proba[:,1]'},'scoring_contract.json')
    mlflow.log_dict({'candidates':results},'candidate_results.json')
    mlflow.log_figure(fig,'holdout_curves.png')
    example = X_train.head(5)
    signature = infer_signature(example,model.predict(example))
    info = mlflow.xgboost.log_model(model,name='fraud_xgboost',signature=signature,input_example=example)
print('Logged run:',run_id,'Model URI:',info.model_uri)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Register and verify exact model version
# MAGIC Registration creates a new version. If it fails, retry only this cell after checking UC privileges (USE CATALOG, USE SCHEMA, CREATE MODEL or ownership / privileges on the existing model). Re-running registration after success creates another version.

# COMMAND ----------
registered = mlflow.register_model(info.model_uri,model_name)
client = MlflowClient()
model_version = str(registered.version)
client.set_model_version_tag(model_name,model_version,'training_run_id',run_id)
client.set_model_version_tag(model_name,model_version,'decision_threshold',str(threshold))
client.set_model_version_tag(model_name,model_version,'gold_version',str(feature_version))
model_uri = f'models:/{model_name}/{model_version}'
loaded = mlflow.xgboost.load_model(model_uri)
np.testing.assert_allclose(loaded.predict_proba(X_test.head(100))[:,1],test_prob[:100],rtol=1e-6,atol=1e-7)
print('PASS: registered model prediction parity')
print('Model URI:',model_uri)
print('Training run ID:',run_id)
print('Decision threshold:',threshold)
print('Gold version:',feature_version)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Next steps
# MAGIC Record model URI/version, run ID and threshold for Notebook 08. Use native XGBoost predict_proba with the exact 17 float64 features in order. Test metrics are synthetic demonstration results, not production fraud detection evidence. Delta history retention limits long-term reproducibility. No endpoint, automatic promotion, calibration or distributed XGBoost is implemented.
