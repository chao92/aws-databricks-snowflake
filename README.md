# AWS · Databricks · Snowflake Hands-on

Enterprise Fraud Detection Lakehouse — 两天个人实战项目，EY 项目交付准备。

## Progress

- [x] AWS Organizations、S3、IAM、SCP、RCP 排查
- [x] Databricks Serverless Workspace（AWS us-west-2）
- [x] Unity Catalog Storage Credential：Assume Role / Self Assume Role / External ID Condition 全部通过
- [ ] External Location、Catalog、Schema、External Volume、S3 读写测试
- [ ] Bronze / Silver / Gold、Auto Loader、Lakeflow Jobs
- [ ] XGBoost、MLflow、Batch Inference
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

以上为目标架构，不代表所有组件已经部署。

## Repository guide

- [完整 Day 1 实验日志](notes/00_day1_full_log.md)
- [AWS 基础设施](notes/01_aws_infrastructure.md)
- [IAM / SCP / RCP](notes/02_iam_scp_rcp.md)
- [Unity Catalog](notes/03_unity_catalog.md)
- [Delta Lake](notes/04_delta_lake.md)
- [Data Engineering](notes/05_data_engineering.md)
- [MLflow](notes/06_mlflow.md)
- [Snowflake](notes/07_snowflake.md)
- [面试笔记](notes/08_interview_questions.md)
- [权限策略参考](policies/README.md)

## Next lab

Create External Location `fraud_s3_location` using `fraud_s3_credential`, then verify actual S3 read/write before ingestion. See `notebooks/README.md`.

## Safety and reproducibility

Personal lab, not a client production deployment. Historical notes are reconstructed from the session, not live configuration exports. User AWS account ID, bucket name and actual External ID are not committed. Databricks vendor principal is retained as a documented reference. Verify current policies and billing before deploying. Keep the remote repository private unless reviewed for publication.
