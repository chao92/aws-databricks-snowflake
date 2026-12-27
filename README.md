# AWS · Databricks · Snowflake Fraud Detection Lakehouse

A hands-on, cloud-executed reference implementation of a fraud analytics and MLOps pipeline using synthetic transactions. The objective is to demonstrate engineering delivery, security integration, reproducibility and operational validation—not production fraud-model accuracy.

## Architecture

```mermaid
flowchart LR
  S3[AWS S3 raw JSON] --> B[Bronze / Auto Loader]
  B --> S[Silver / quality and MERGE]
  S --> G[Gold / analytics and temporal features]
  G --> T[XGBoost training / MLflow]
  T --> R[Unity Catalog model registry]
  G --> I[Batch inference]
  R --> I
  I --> M[PSI and performance monitoring]
  G --> E[Versioned Parquet delivery]
  I --> E
  M --> E
  E --> X[S3 exchange / Oregon]
  X --> W[Snowflake external stage / Ohio]
  W --> C[INFER_SCHEMA and COPY INTO]
  C --> A[Native analytics and ML tables]
  A --> L[Isolated CDC lab / Streams and Tasks]
```

Databricks orchestrates Bronze → Silver → Gold → batch inference → monitoring with Lakeflow Jobs. Training is separate. Snowflake reads the exchange prefix through a dedicated read-only IAM role and storage integration. See [architecture](docs/architecture.md).

## Observed results

| Metric | Result |
|---|---:|
| Synthetic clean transactions | 100,000 |
| Temporal train / validation / test | 60,000 / 30,000 / 10,000 |
| Model features / candidates | 17 / 4 |
| Validation AP, baseline → selected | 0.02932 → 0.03304 (+12.7% relative) |
| Test AP / ROC-AUC | 0.03892 / 0.81262 |
| Test precision / recall / F1 | 5.54% / 29.51% / 0.09326 |
| Test prevalence | 0.61% |
| Registered model | Version 1 |
| Monitoring | 18 metrics; 2 high, 1 moderate, 15 stable |
| Lakeflow run | 5/5 tasks succeeded; reported 5m 16s |
| Snowflake import | 5/5 tables; 10,554 rows reconciled |
| Snowflake CDC | 4 change records; 2/2 tasks succeeded |
| CDC validation / replay | 5 source, 5 target, 0 mismatches; two PASS audit records |

Results were observed in the cloud UI or reported during the exercise; rounded model metrics are not production performance guarantees. Row-count reconciliation is not a full content checksum. The CDC lab separately verified bidirectional set differences and key uniqueness.

## Implementation and reproduction

1. Configure AWS S3, IAM, organization guardrails and Unity Catalog using the existing infrastructure notes and policy templates. Do not deploy policy examples blindly.
2. Import notebooks 01–05 into Databricks. Supply bucket parameters; generate and ingest the known synthetic batches in sequence. Notebook 06 is an isolated Delta operations lab.
3. Configure notebook environments for 07–09 using unquoted requirement entries, then train, register, score and monitor the model. Use the actual registered version. Export your actual Lakeflow job configuration to `workflows/`.
4. Run notebook 10 to export an immutable delivery and `_READY.json` manifest. Save its delivery ID.
5. In Snowflake, execute 01–02 to create resources and establish AWS trust. Replace template placeholders with your own settings. Execute 03 for one delivery and verify all five counts.
6. Execute 04 in numbered sections (not Run All). Capture Stream rows before consumption, execute the root task, inspect history and audit, repeat once without new changes, then suspend tasks. Disable adaptive compute or suspend standard compute as appropriate.

## Repository map

- `notebooks/`: Databricks source notebooks 01–10.
- `snowflake/`: environment, integration, initial load, CDC lab and optional read-only content reconciliation.
- `policies/`: IAM and organization security reference templates.
- `workflows/`: actual exported Lakeflow job configuration (add your redacted export).
- `notes/`: implementation logs, security incidents, interview notes and limitations.
- `docs/`: architecture and execution evidence index.

## Engineering lessons

- Explicit organization-level denies override IAM allows; narrowly scope cross-account STS exceptions to the intended role and principal.
- Serverless dependency initialization requires valid unquoted requirement strings; interactive shell quoting is not an environment entry.
- Chronological holdout and historical-only windows protect temporal evaluation; AP is a useful ranking metric under severe imbalance.
- Model version, Delta snapshot and decision threshold belong in the inference contract.
- Immutable delivery paths and manifest-based reconciliation simplify cross-platform handoff. COPY file history is not business-key deduplication.
- Snowflake tasks execute asynchronously. A successful SQL task is not a substitute for business validation.

## Scope

This is an offline synthetic-data reference implementation, not a production service. Gold is a full refresh; inference is pinned to the training snapshot; cross-platform delivery is manual and full-snapshot; CDC is a separate Snowflake lab. No live serving, automatic model promotion, full concurrency tests or production security certification. See [limitations](notes/14_project_limitations.md).
