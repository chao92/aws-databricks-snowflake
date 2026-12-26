# Day 2 — Delta Lake, MLOps and workflow delivery

Status: notebook and workflow completion reported by the user. Numerical outputs below are design expectations unless independently recorded from the workspace.

| Module | Implementation | Evidence to retain |
|---|---|---|
| 05 Gold (prior milestone) | Daily/merchant analytics, 17 features, historical windows, chronological split | Feature schema and split counts |
| 06 Delta operations | Isolated lab, UPDATE/DELETE/MERGE, time travel, RESTORE, OPTIMIZE, VACUUM DRY RUN | History and lab validation |
| 07 Training | CPU XGBoost, weighted candidates, validation AP, early stopping, F1 threshold, held-out evaluation, MLflow and UC registration | Experiment metrics, model version, feature snapshot, scoring contract |
| 08 Inference | Registered model loading, ordered features, fixed threshold, versioned prediction MERGE | Prediction count, repeat-run validation |
| 09 Monitoring | Feature/score PSI, labeled performance, review policy, persisted monitoring records | Drift and monitoring tables |
| Lakeflow Jobs | Serverless DAG 03 -> 04 -> 05 -> 08 -> 09, job parameters, task retries | Exported job definition and successful run screenshot |

## Expected data reconciliation

- Bronze: 100,070 physical rows; Silver: 100,000 valid unique rows, 30 quarantined rows, 40 duplicate rows.
- Gold: 100,000 rows, 17 model features; train/validation/test: 60,000/30,000/10,000.
- Default offline inference: 10,000 test predictions per model/data version; repeated run adds zero records.
- Monitoring: 17 feature PSI metrics and one score PSI metric; one summary for the selected monitoring scope.

## Engineering decisions

- Split by event time; use strictly historical features to avoid future-data leakage (assumes historical events were available at prediction time).
- Select models and decision thresholds on validation only; test is final evaluation.
- Log model parameters, metrics, data versions, signature and scoring contract; register model in Unity Catalog.
- Use training-linked snapshot for offline inference parity, not new production data.
- PSI thresholds are heuristics; REVIEW prompts investigation rather than automatic retraining.
- Single-node XGBoost is appropriate for this small synthetic dataset; no paid serving endpoint required.

## Troubleshooting

Serverless job environment rejected quoted package requirement strings. See `09_lakeflow_jobs.md` for the incident and resolution. Earlier notebooks also required Spark Connect-compatible append mode with a directory existence guard instead of errorifexists. This guard assumes sequential execution, not concurrency-safe publishing.

## Actual results to fill from Databricks

| Item | Actual result |
|---|---|
| Registered model version | 1 configured in job; confirm registry |
| Gold training version | TBD |
| Validation AP / threshold | TBD |
| Test AP / ROC-AUC / precision / recall | TBD |
| Monitoring status / highest PSI | TBD |
| Job run duration / retry history | TBD |

## Next milestone

Snowflake integration on AWS: export curated Parquet to a dedicated S3 prefix, configure separate least-privilege storage integration, external stage, COPY INTO, streams/tasks and cross-platform reconciliation. Not yet implemented.
