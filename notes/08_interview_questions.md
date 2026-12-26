# EY interview notes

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
