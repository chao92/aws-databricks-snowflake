# IAM, SCP & RCP

## 2. 核心概念

| 概念 | 含义 |
|---|---|
| IAM | Identity and Access Management，身份和权限管理 |
| IAM Role | 可临时承担的身份，不需长期密钥 |
| Trust Policy | 谁可以承担角色，包含 Principal 和条件 |
| Permissions Policy | 角色能够操作哪些资源 |
| STS | Security Token Service，签发临时凭证 |
| External ID | 第三方跨账户访问的验证条件，防止 confused deputy |
| SCP | Service Control Policy，限制组织成员账户身份的最大权限，不直接授权 |
| RCP | Resource Control Policy，限制组织资源可受到的访问，不直接授权 |
| ARN | Amazon Resource Name，资源标识 |
| Unity Catalog | Databricks 统一治理、权限和元数据管理 |
| Storage Credential | 注册云存储访问身份 |
| External Location | 将云存储路径与 credential 绑定 |

Explicit Deny 优先于 Allow。SCP 不限制 management account 自身的身份；组织 Root 下成员账户继承相关策略。Root 是组织层级，不等同于 AWS root user。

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

### 3.3 Databricks Assume Role 失败

初始测试：Assume Role Failed，Self Assume Role / External ID Condition Skipped。

`ManagedAccountResourceControlPolicy` 绑定 Root，`DenyAnyoneOutsideMyOrgAndAWS` 包含 `sts:*` 和 `s3:*`，按组织 ID 限制外部身份。Databricks 官方角色属于外部 AWS 账户；Trust Policy Allow 无法覆盖 RCP Deny。

修复：创建 `CustomDataPerimeterPolicy`，先绑定替代策略到 Root，再 Detach 原 RCP（不删除原策略），保留 `RCPFullAWSAccess`。替代策略保留非 STS 服务的原限制和原 SourceAccount/SourceOrgID 规则；对指定 IAM Role 的 STS 请求设置 Databricks Principal 例外。随后 Assume Role 与 External ID Condition 通过。

注意：操作顺序是此前采用的方案，用户后续测试支持其有效性，但未直接读取 AWS 当前 Targets。应核对实际绑定，并保留原策略以便回滚。Root 级变更影响多个成员账户。测试通过不等于组织全部安全规则已完成回归测试。

### 3.4 Self Assume Role 失败

报错：`INVALID_PARAMETER_VALUE: The IAM role for this storage credential was found to be non self-assuming.`

第一次 AssumeRole 使用外部 Databricks 身份；第二次使用本账户角色，受本组织 SCP 限制。原 `UsWest2Partitional.NotAction` 未包含 `sts:AssumeRole`。

修复：添加 `sts:AssumeRole`（不需要 `sts:*`）。同时 AWS Validator 报告原始 SCP 的五个无效例外，删除以下五项：

- `builderid:*`
- `lightsail:CheckSubdomainAvailability`
- `lightsail:CreateSubdomain`
- `lightsail:DeleteSubdomain`
- `lightsail:UpdateSubdomainAssociation`

其余 Statement 保持不变。删除 NotAction 例外会缩小允许通过该 Deny 的范围，可能影响对应功能；不要把这当成通用生产配置。

最终 `UsWest2Partitional.NotAction` 末尾新增：

```json
"s3:*",
"sts:AssumeRole"
```

### 3.5 最终验证（用户已确认）

| 测试 | 结果 |
|---|---|
| Assume Role | Success |
| Self Assume Role | Success |
| External ID Condition | Success |

仅证明 Storage Credential 身份验证通过。尚未验证实际 S3 读写。

## 4. AWS IAM 配置记录

- Role: `DatabricksS3AccessRole`
- Customer managed policy: `DatabricksS3AccessPolicy`
- Role ARN: `arn:aws:iam::<AWS_ACCOUNT_ID>:role/DatabricksS3AccessRole`
- Databricks Principal: `arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL`
- Databricks credential: `fraud_s3_credential`

### 4.1 Trust Policy（最终模板）

初始创建时使用 External ID `0000`，创建 Storage Credential 后替换为真实 External ID，并增加自身 Role ARN。真实 ID 不写入笔记；从 Databricks credential 页面获取。

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"AWS": [
      "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL",
      "arn:aws:iam::<AWS_ACCOUNT_ID>:role/DatabricksS3AccessRole"
    ]},
    "Action": "sts:AssumeRole",
    "Condition": {"StringEquals": {"sts:ExternalId": "<ACTUAL_EXTERNAL_ID>"}}
  }]
}
```

### 4.2 Permissions Policy

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Sid":"S3BucketAccess","Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation","s3:ListBucketMultipartUploads"],"Resource":"arn:aws:s3:::<S3_BUCKET_NAME>"},
    {"Sid":"S3ObjectAccess","Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListMultipartUploadParts","s3:AbortMultipartUpload"],"Resource":"arn:aws:s3:::<S3_BUCKET_NAME>/*"},
    {"Sid":"SelfAssumeRole","Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:iam::<AWS_ACCOUNT_ID>:role/DatabricksS3AccessRole"}
  ]
}
```

创建 Policy 后必须 Attach 到 Role。Bucket ARN 用于 bucket 操作，带 `/*` 的 Object ARN 用于对象操作。权限允许删除对象但未授予删除 bucket。此配置假设 SSE-S3，不含自定义 KMS、SNS、SQS 权限。

## 5. RCP 替代策略设计记录

完整备份见配套 JSON。设计为四条 Statement：
1. `DenyExternalAccessToOtherServices`：原第一条除 STS 外的服务保护。
2. `DenyExternalSTSForOtherRoles`：使用 NotResource 排除指定 Role，其他资源保留原跨组织 Deny。
3. `ProtectDatabricksRole`：目标 Role 仅对指定外部 Databricks Principal 例外，其他符合原 Deny 条件的外部身份仍拒绝。
4. `DenyAWSWhenItsNotMyOrgsSourceAccount`：原第二条保持不变。

RCP 例外不授予权限；Trust Policy、External ID、IAM、SCP 仍有效。不要关闭整个 SCP/RCP 功能。Snowflake 后续需要独立角色和精确例外，不应复用 Databricks 信任关系。

## 6. 常用排查命令（只读）

```bash
aws sts get-caller-identity
aws iam get-role --role-name DatabricksS3AccessRole --query 'Role.AssumeRolePolicyDocument' --output json
aws iam list-attached-role-policies --role-name DatabricksS3AccessRole
```

CloudTrail Event History 可按 Region 搜索 AssumeRole；失败的跨账户请求可能不记录在目标账户中。本次未找到相关 Event，因此根因判断结合 Policy 内容和前后测试结果，而非审计日志。
