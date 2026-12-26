# Unity Catalog

All three storage credential checks passed (Assume Role, Self Assume Role, and External ID Condition).

## 7. Pending steps

- [ ] Create the external location `fraud_s3_location` at `s3://<S3_BUCKET_NAME>/` using `fraud_s3_credential`.
- [ ] Test S3 list, read, write, and delete operations using test objects only. Start with file events disabled and use directory listing.
- [ ] Create the `fraud_platform` catalog and the bronze, silver, gold, and ml schemas.
- [ ] Create the external volume `fraud_platform.bronze.raw_data` at `s3://<S3_BUCKET_NAME>/raw/`.
- [ ] Write and read back a test file in a notebook. Confirm the object exists in the AWS console.
- [ ] Generate synthetic transactions, build the Bronze, Silver, and Gold layers, and work through Lakeflow Jobs, MLflow, XGBoost, and Snowflake.


Next, create the external location and verify S3 reads and writes.
