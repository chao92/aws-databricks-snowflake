# Architecture and data contracts

| Layer | Responsibility | State / contract |
|---|---|---|
| AWS S3 (us-west-2) | raw JSON and exchange Parquet | immutable published files |
| Unity Catalog | permissions and logical storage mapping | external raw and exchange volumes; managed checkpoint volume |
| Bronze | Auto Loader | directory listing, checkpoint, rescued fields |
| Silver | validation, deduplication, quarantine | insert-only MERGE and batch audit |
| Gold | analytics and point-in-time features | Delta snapshots, chronological split |
| ML | training, registration, inference, monitoring | model version, run ID, feature order, threshold, data versions |
| Exchange | five Parquet snapshots | delivery ID, per-table version/count, `_READY.json` published last |
| Snowflake (us-east-2) | native SQL analytics | stage, schema inference, COPY history |
| CDC lab | isolated source/target synchronization | standard stream offset, MERGE, dependent audit task |

## Control and data planes

Databricks uses its own IAM role for S3 access; Snowflake assumes a separate read-only role restricted to the exchange prefix. Organization RCP exceptions apply to named external principals and named roles; role trust still checks External ID. After assumption the role session is an internal-account identity. No static AWS keys are needed for this exchange. The account regions differ, so cross-region transfer can cost extra.

## Orchestration

```mermaid
flowchart LR
 B[03 Bronze] --> S[04 Silver] --> G[05 Gold] --> I[08 Inference] --> M[09 Monitoring]
 T[07 Training - separate manual execution] --> R[Registered model] --> I
```

```mermaid
flowchart LR
 S[CDC source] --> X[Standard stream] --> A[Root task / MERGE] --> T[Current target]
 A --> V[Child task / validate] --> L[Audit table]
 T --> V
 S --> V
```

The Lakeflow DAG was executed successfully; a separate scheduled training job was not verified. The Snowflake root task was manually triggered with no schedule. The cross-platform export/load is not yet part of a unified scheduled DAG.
