# AWS infrastructure

## 1. 环境与架构

- AWS Organizations：Management Account、Identity Delegated Admin、New Project（成员账户）。
- AWS Marketplace：Databricks Data Intelligence Platform；订阅与 Databricks 登录是不同层次。实际计费关联及试用余额仍需核实。
- Databricks：Premium Serverless Workspace，名称 `workspace`，AWS `us-west-2`，Default Storage，Serverless only，已有 `metastore_aws_us_west_2`。
- S3：`<S3_BUCKET_NAME>`（沿用此前配置名称，核对实际 bucket），Region `us-west-2`。
- 不需要 Aurora、EC2 或自建 VPC 来完成此次 serverless 项目。

```text
Databricks Notebook / Jobs
  → Unity Catalog External Location（待创建）
  → Storage Credential
  → AWS STS AssumeRole / Self-assume
  → IAM Role + Permissions Policy
  → S3 Bucket
```


## 3. 故障排查记录（按实际操作顺序）

### 3.1 Marketplace / 账户设置

最初 AWS Marketplace 提示账户无法购买付费 offer。检查 Paid Plan 与 Advanced AWS Features；截图确认 Advanced Features 已激活。启用后仍存在自动生成的 SCP/RCP。预算告警不是硬性消费上限，Marketplace 费用不一定可用 AWS credits 抵扣。

### 3.2 S3 创建失败

报错：`Failed to create bucket — s3:CreateBucket permission is required`。
登录身份为 New Project 的 `AccountFullAccessRole`（federated role）。即便 Role 名称包含 FullAccess，也不能覆盖组织级 Deny。

排查：
- `BudgetsSpendLimitDenyNewWorkloads`：不包含 S3 CreateBucket；但含 `rds:StartDBCluster` / `rds:StartDBInstance`，若绑定生效可能影响此前 Aurora 启动。
- `ManagedAccountSecurityControlPolicy`：保护 managed/ 路径的角色与防止组织退出，与本项目普通 IAM Role 不直接冲突。
- `AdvancedModeRegionRestrictionSecurityControlPolicy`：绑定 Root。`UsWest2Partitional` 使用 Deny + NotAction，Oregon 中不在例外列表的操作被拒绝。

修复：在 `UsWest2Partitional.NotAction` 添加 `s3:*`。用户确认 S3 创建成功。
