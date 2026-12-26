# AWS infrastructure

## 1. Environment and architecture

- AWS Organizations includes the management account, Identity Delegated Admin, and the New Project member account.
- AWS Marketplace manages the Databricks Data Intelligence Platform subscription separately from Databricks sign-in. Verify the billing account and remaining trial balance.
- The Premium Databricks workspace `workspace` runs on AWS in `us-west-2` with serverless compute only, default storage, and the existing `metastore_aws_us_west_2`.
- S3 uses `<S3_BUCKET_NAME>` in `us-west-2`. Verify the bucket name from the earlier configuration.
- This serverless lab requires no Aurora, EC2, or custom VPC.

```text
Databricks Notebook / Jobs
  → Unity Catalog External Location (pending)
  → Storage Credential
  → AWS STS AssumeRole / Self-assume
  → IAM Role + Permissions Policy
  → S3 Bucket
```


## 3. Troubleshooting in chronological order

### 3.1 Marketplace and account settings

AWS Marketplace initially reported that the account could not purchase paid offers. The review covered the Paid Plan and Advanced AWS Features. A screenshot confirmed that Advanced Features were active. Automatically generated SCPs and RCPs remained in place. Budget alerts do not cap spending, and AWS credits may exclude Marketplace charges.

### 3.2 S3 bucket creation failed

AWS returned `Failed to create bucket — s3:CreateBucket permission is required`.
The session used the federated `AccountFullAccessRole` in New Project. Even a role named FullAccess cannot override an organization-level deny.

The investigation covered three policies.
- `BudgetsSpendLimitDenyNewWorkloads` omitted S3 CreateBucket but included `rds:StartDBCluster` and `rds:StartDBInstance`. If active, it could have affected the earlier Aurora startup.
- `ManagedAccountSecurityControlPolicy` protects roles under `managed/` and prevents accounts from leaving the organization. It did not directly conflict with this project's IAM role.
- `AdvancedModeRegionRestrictionSecurityControlPolicy` was attached to the organization root. Its `UsWest2Partitional` statement used Deny with NotAction to block actions outside the exception list in Oregon.

After adding `s3:*` to `UsWest2Partitional.NotAction`, the user confirmed that bucket creation succeeded.
