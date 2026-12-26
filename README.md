# AWS · Databricks · Snowflake Hands-on

Enterprise Fraud Detection Lakehouse — a personal lab to prepare for EY project delivery.

## Progress

- [x] Troubleshoot AWS Organizations, S3, IAM, SCPs, and RCPs
- [x] Databricks Serverless Workspace (AWS us-west-2)
- [x] Unity Catalog Storage Credential passed Assume Role, Self Assume Role, and External ID Condition checks
- [x] External Location, Catalog, Schema, External Volume, S3 read and write tests
- [x] Bronze / Silver / Gold, Auto Loader, Lakeflow Jobs
- [x] XGBoost, MLflow, Batch Inference
- [ ] Snowflake on AWS

## Architecture

```mermaid
flowchart TD
    S[AWS S3] --> B[Databricks Bronze]
    B --> C[Silver]
    C --> G[Gold]
    G --> M[XGBoost / MLflow]
    G --> D[SQL Analytics]
    S --> F[Snowflake Stage / SQL]
```

Only the Snowflake integration remains pending.

## Repository guide

- [Full lab log](notes/00_day1_full_log.md)
- [AWS infrastructure](notes/01_aws_infrastructure.md)
- [IAM / SCP / RCP](notes/02_iam_scp_rcp.md)
- [Unity Catalog](notes/03_unity_catalog.md)
- [Delta Lake](notes/04_delta_lake.md)
- [Data Engineering](notes/05_data_engineering.md)
- [MLflow](notes/06_mlflow.md)
- [Snowflake](notes/07_snowflake.md)
- [Interview notes](notes/08_interview_questions.md)
- [Access policy reference](policies/README.md)

## Next lab

Set up [Snowflake on AWS](notes/07_snowflake.md), connect to S3 through a storage integration and external stage, and load data with `COPY INTO`.

## Safety and reproducibility

Personal lab, not a client production deployment. Historical notes are reconstructed from the session, not live configuration exports. User AWS account ID, bucket name and actual External ID are not committed. Databricks vendor principal is retained as a documented reference. Verify current policies and billing before deploying. Keep the remote repository private unless reviewed for publication.
