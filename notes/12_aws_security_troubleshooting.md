# AWS security and operational incident log

| Incident | Root cause / evidence | Resolution |
|---|---|---|
| Databricks S3/STS validation | Region-restriction SCP denied necessary operations | Adjusted exceptions for required S3 and STS operations; preserved other restrictions |
| Databricks external role assumption | Organization RCP denied external identity | Custom data perimeter with scoped Databricks role/principal exception; role trust and self-assumption configured |
| File events test | Missing bucket notification permission | Used directory listing instead; did not expand permissions for optional notifications |
| Spark Connect errorifexists | Unsupported save mode | User switched to overwrite after existence/completion guard; only for a new destination, no concurrent writers |
| Serverless Job initialization | Literal quotes in MLflow/XGBoost/sklearn dependency entries | Removed surrounding quotes in environment UI, kept version constraints; successful job reported |
| Snowflake AssumeRole | Existing RCP excluded only Databricks role | Added Snowflake role to NotResource list and separate principal-specific Deny protection; preserved other rules; LIST and load succeeded |
| Snowflake Run All | Asynchronous tasks and non-repeatable mutations | Fresh CDC_LAB_V2; execute sections separately |
| Adaptive warehouse shutdown | SUSPEND not supported by actual warehouse | Use DISABLE instead; user reported completion |

## Security design

SCP restricts identities in member accounts; RCP restricts access to resources in member accounts. Explicit Deny wins over IAM Allow. For Snowflake, use a distinct role, exact external IAM user in trust, External ID, and only GetBucketLocation/ListBucket/GetObject/GetObjectVersion for the exchange prefix. No PutObject or DeleteObject. RCP exception does not itself grant permission.

Do not use an Allow-only workaround or detach the full organization guardrail. Back up and review existing policies, evaluate inherited constraints, modify only the relevant statements, and verify both intended access and denied paths. Negative permission tests were not separately demonstrated in this lab. Templates are not a complete organization policy deployment.

Public repository: remove actual account IDs, External IDs, role principal identifiers, bucket names, personal workspace paths, tokens and screenshots containing those values. Review historical commits too.
