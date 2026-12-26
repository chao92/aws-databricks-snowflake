# AWS and Databricks Hands-on Lab — Day 1 Technical Notes

Date: 2026-12-24 | Project: Enterprise Fraud Detection Lakehouse | Goal: Prepare for EY project delivery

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

## 2. Key concepts

| Term | Meaning |
|---|---|
| IAM | Identity and Access Management |
| IAM Role | An identity that can be assumed temporarily without long-term keys |
| Trust Policy | Specifies which principals can assume a role and under what conditions |
| Permissions Policy | Defines which actions a role can perform on which resources |
| STS | Security Token Service issues temporary credentials |
| External ID | A condition for third-party cross-account access that helps prevent the confused deputy problem |
| SCP | A service control policy limits maximum permissions for identities in member accounts without granting access |
| RCP | A resource control policy limits access to organization resources without granting access |
| ARN | Amazon Resource Name, an identifier for an AWS resource |
| Unity Catalog | Centralized governance, access control, and metadata management in Databricks |
| Storage Credential | Represents an identity used to access cloud storage |
| External Location | Associates a cloud storage path with a storage credential |

An explicit deny overrides an allow. Member accounts inherit applicable policies from the organization root. SCPs do not restrict identities in the management account. The organization root is a level in the hierarchy, distinct from an AWS account’s root user.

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

### 3.3 Databricks Assume Role failed

The initial Assume Role check failed. Databricks skipped Self Assume Role and External ID Condition.

The organization root had `ManagedAccountResourceControlPolicy` attached. Its `DenyAnyoneOutsideMyOrgAndAWS` statement covered `sts:*` and `s3:*` and restricted external identities by organization ID. The Databricks role belongs to an external AWS account. An allow in the trust policy could not override the RCP deny.

The lab attached `CustomDataPerimeterPolicy` to the root before detaching the original RCP. It retained the original policy for rollback and kept `RCPFullAWSAccess` attached. The replacement preserved restrictions on non-STS services and the SourceAccount and SourceOrgID rules. It exempted the Databricks principal for STS requests targeting the designated IAM role. Assume Role and External ID Condition then passed.

Follow-up tests support this sequence, but current AWS policy targets were never checked directly. Verify the attachments and keep the original policy for rollback. Root-level changes affect multiple member accounts. The credential tests covered only part of the organization's security rules.

### 3.4 Self Assume Role failed

Databricks returned `INVALID_PARAMETER_VALUE: The IAM role for this storage credential was found to be non self-assuming.`

The first AssumeRole call used the external Databricks identity. The second used a local role subject to the organization’s SCP. The original `UsWest2Partitional.NotAction` omitted `sts:AssumeRole`.

Adding `sts:AssumeRole` was sufficient. The broader `sts:*` exception was unnecessary. AWS Validator also flagged five invalid exceptions in the original SCP. The following entries were removed.

- `builderid:*`
- `lightsail:CheckSubdomainAvailability`
- `lightsail:CreateSubdomain`
- `lightsail:DeleteSubdomain`
- `lightsail:UpdateSubdomainAssociation`

All other statements stayed unchanged. Removing NotAction exceptions broadens the deny and may disrupt the affected features. Avoid using this lab configuration as a general production template.

The following entries were appended to `UsWest2Partitional.NotAction`.

```json
"s3:*",
"sts:AssumeRole"
```

### 3.5 Final validation confirmed by the user

| Test | Result |
|---|---|
| Assume Role | Success |
| Self Assume Role | Success |
| External ID Condition | Success |

These checks confirmed storage credential authentication only. S3 reads and writes remain unverified.

## 4. AWS IAM configuration

- Role: `DatabricksS3AccessRole`
- Customer managed policy: `DatabricksS3AccessPolicy`
- Role ARN: `arn:aws:iam::<AWS_ACCOUNT_ID>:role/DatabricksS3AccessRole`
- Databricks Principal: `arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL`
- Databricks credential: `fraud_s3_credential`

### 4.1 Final trust policy template

The initial trust policy used the placeholder external ID `0000`. After creating the storage credential, the lab replaced the placeholder with the actual external ID and added the role’s own ARN. Retrieve the ID from the Databricks credential page and keep it out of these notes.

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

Attach the policy to the role after creating it. Use the bucket ARN for bucket operations and the object ARN ending in `/*` for object operations. The policy permits deleting objects but excludes bucket deletion. It assumes SSE-S3 and omits permissions for custom KMS keys, SNS, and SQS.

## 5. Replacement RCP design

The accompanying JSON contains the full backup. The replacement uses four statements.
1. `DenyExternalAccessToOtherServices` retains the first statement’s protections for all covered services except STS.
2. `DenyExternalSTSForOtherRoles` uses NotResource to exclude the designated role and preserves the cross-organization deny for other resources.
3. `ProtectDatabricksRole` exempts only the specified external Databricks principal for the target role. Other external identities matching the original deny conditions remain blocked.
4. `DenyAWSWhenItsNotMyOrgsSourceAccount` preserves the original second statement unchanged.

An RCP exception grants no permissions. The trust policy, external ID, IAM permissions, and SCPs still apply. Keep SCPs and RCPs enabled. Give Snowflake its own role and narrowly scoped exceptions, separate from the Databricks trust relationship.

## 6. Read-only troubleshooting commands

```bash
aws sts get-caller-identity
aws iam get-role --role-name DatabricksS3AccessRole --query 'Role.AssumeRolePolicyDocument' --output json
aws iam list-attached-role-policies --role-name DatabricksS3AccessRole
```

Search CloudTrail Event History for AssumeRole by region. Failed cross-account requests may leave no record in the target account. No matching event was found during this lab, so the diagnosis relied on policy contents and test results before and after the changes.

## 7. Pending steps

- [ ] Create the external location `fraud_s3_location` at `s3://<S3_BUCKET_NAME>/` using `fraud_s3_credential`.
- [ ] Test S3 list, read, write, and delete operations using test objects only. Start with file events disabled and use directory listing.
- [ ] Create the `fraud_platform` catalog and the bronze, silver, gold, and ml schemas.
- [ ] Create the external volume `fraud_platform.bronze.raw_data` at `s3://<S3_BUCKET_NAME>/raw/`.
- [ ] Write and read back a test file in a notebook. Confirm the object exists in the AWS console.
- [ ] Generate synthetic transactions, build the Bronze, Silver, and Gold layers, and work through Lakeflow Jobs, MLflow, XGBoost, and Snowflake.

## 8. EY interview talking points

> I configured a Databricks Serverless workspace on AWS and implemented cross-account S3 access using Unity Catalog storage credentials and an IAM role. I diagnosed organization-level region restrictions and resource perimeter controls, introduced scoped exceptions, and verified AssumeRole, self-assumption, and External ID checks. The next step is validating data access and building the lakehouse pipelines.

I built this project as a personal lab. I have not deployed it in a client production environment. Organization-wide policy changes should include approval, testing, auditing, and a rollback plan.

## 9. Official references used during the lab

- https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual
- https://docs.aws.amazon.com/accounts/latest/reference/scps-and-rcps-for-projects.html
- https://docs.aws.amazon.com/organizations/latest/userguide/orgs_manage_policies_scps.html
- https://docs.aws.amazon.com/organizations/latest/userguide/orgs_policies_detach.html
- https://docs.aws.amazon.com/IAM/latest/UserGuide/access-analyzer-reference-policy-checks.html

These notes document configuration details, errors, and user-confirmed results from the session. They do not reflect a live AWS configuration export. Keep account identifiers, actual external IDs, and private policies out of public GitHub repositories.
