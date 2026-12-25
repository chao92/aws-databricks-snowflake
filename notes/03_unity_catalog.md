# Unity Catalog

已确认：Storage Credential 的 Assume Role、Self Assume Role、External ID Condition 全部 Success。

## 7. 下一步（尚未执行）

- [ ] 创建 External Location `fraud_s3_location`，URL `s3://<S3_BUCKET_NAME>/`，选择 `fraud_s3_credential`。
- [ ] 测试 S3 List / Read / Write / Delete（仅测试对象）。初期关闭 file events，使用 directory listing。
- [ ] 创建 `fraud_platform` catalog 与 bronze / silver / gold / ml schema。
- [ ] 创建 External Volume `fraud_platform.bronze.raw_data`，位置 `s3://<S3_BUCKET_NAME>/raw/`。
- [ ] 用 Notebook 写入并读回测试文件，AWS Console 确认对象存在。
- [ ] 模拟交易数据、Bronze/Silver/Gold、Lakeflow Jobs、MLflow/XGBoost、Snowflake。


下一步：先创建 External Location，再验证 S3 实际读写。
