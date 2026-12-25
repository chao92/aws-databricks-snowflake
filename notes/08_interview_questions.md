# EY interview notes

## 8. EY 面试表达

> I configured a Databricks Serverless workspace on AWS and implemented cross-account S3 access using Unity Catalog storage credentials and an IAM role. I diagnosed organization-level region restrictions and resource perimeter controls, introduced scoped exceptions, and verified AssumeRole, self-assumption, and External ID checks. The next step is validating data access and building the lakehouse pipelines.

这是个人 hands-on 项目，不是客户生产环境交付。组织级策略变更应经过审批、测试、审计和回滚计划。


## 9. 官方参考（此前操作使用的文档入口）

- https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual
- https://docs.aws.amazon.com/accounts/latest/reference/scps-and-rcps-for-projects.html
- https://docs.aws.amazon.com/organizations/latest/userguide/orgs_manage_policies_scps.html
- https://docs.aws.amazon.com/organizations/latest/userguide/orgs_policies_detach.html
- https://docs.aws.amazon.com/IAM/latest/UserGuide/access-analyzer-reference-policy-checks.html

本笔记依据本次对话中的配置、错误和用户确认结果整理；不是实时 AWS 配置导出。不要将账户标识、真实 External ID 或私有策略直接提交公开 GitHub。
