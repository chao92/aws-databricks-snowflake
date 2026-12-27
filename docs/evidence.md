# Execution evidence index

Place your locally saved, redacted PNGs under `docs/screenshots/`. The following are expected filenames; this update does not include raw screenshots.

| File | Evidence |
|---|---|
| 01_medallion_architecture.png | Unity Catalog objects |
| 02_mlflow_experiment.png | MLflow runs and metrics |
| 02b_mlflow_model_comparison.png | Candidate selection |
| 03_model_registry.png | Registered version 1 |
| 04_batch_predictions.png | Persisted prediction rows |
| 05_model_monitoring.png | Model performance |
| 05b_feature_drift_metrics.png | PSI metrics |
| 06_lakeflow_dag.png | Five task DAG |
| 07_lakeflow_success.png | Successful job |
| 08_snowflake_external_stage.png | S3 listing |
| 09_snowflake_copy_history.png | Prediction file loaded |
| 10_snowflake_reconciliation.png | Five counts pass |
| 11_snowflake_streams.png | Four CDC rows |
| 12_snowflake_task_graph.png | SHOW TASKS dependency evidence (not necessarily a graph screenshot) |
| 13_snowflake_task_success.png | Both tasks succeeded |
| 14_snowflake_cdc_validation.png | Audit pass |
| 14b_snowflake_stream_consumed.png | Zero unconsumed changes |
| 15_snowflake_idempotency.png | Two PASS audit rows |

Redact emails, bucket names, account identifiers, private workspace paths and any sensitive identifiers before publication.
