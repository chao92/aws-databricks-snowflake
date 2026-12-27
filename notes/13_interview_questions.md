# Interview preparation — engineering delivery

**Describe the end-to-end project.** Synthetic transactions land in S3; Auto Loader and Delta tables implement Bronze/Silver/Gold. Temporal features feed XGBoost, tracked and registered with MLflow and Unity Catalog. A five-task Lakeflow job executes offline inference and monitoring. Five tables are exported as versioned Parquet and loaded into Snowflake through read-only cross-account integration. A separate Streams/Tasks lab demonstrates CDC and replay safety.

**Why Delta over raw Parquet?** Delta adds a transaction log, ACID semantics and versioned snapshots. Export an active snapshot, not the physical directory, to avoid reading obsolete files.

**How did you avoid temporal leakage?** Chronological splits and historical-only feature windows. Prior transactions can cross split boundaries when available at prediction time; future labels cannot.

**Why AP rather than accuracy?** Severe imbalance makes accuracy misleading. AP weights precision by recall increments and measures ranking quality across thresholds. Selected candidate improved validation AP from 0.02932 to 0.03304. Test AP 0.03892 against prevalence 0.0061; low precision/recall mean not production-ready.

**What is MLflow vs Unity Catalog?** Tracking records runs, artifacts, params and metrics; registry governs named model versions. Scoring contract pins features, threshold and data version.

**How do you handle new data?** Ingestion checkpoint and Silver audit/MERGE support known batches; current Gold is full refresh, inference uses fixed snapshot. Generalize discovery, point-in-time lookback and changed-key scoring before live production.

**How did you debug cross-account access?** Distinguished trust from permission policies, SCP from RCP; inspected explicit deny, scoped exceptions to specific role and external principal, preserved other denies, validated actual LIST and COPY. Never broadened Snowflake S3 rights to write/delete.

**How does Snowflake load data?** Storage integration assumes role, stage references S3, INFER_SCHEMA reads Parquet metadata, COPY INTO materializes rows in native tables. File history supports short-term retry, not deduplication across new snapshots.

**What is a Stream?** Offset over table change tracking, not a full operation log. Standard stream update is usually before/after DELETE/INSERT. SELECT does not consume; committed DML advances offset.

**How did you validate idempotency?** Executed CDC graph twice without new changes. Both audit results 5/5 rows, 0 mismatch; first run stream empty. This is sequential no-change replay, not proof of concurrency safety.

**How do you monitor drift?** PSI uses reference-defined bins; score drift and feature drift need no label, AP/recall do. High PSI is a review signal, not automatic retraining. Two high-drift features observed; root causes not independently verified.

**What would you improve?** Dynamic batch discovery, incremental features, delayed label monitoring, business-key upsert across deliveries, dedicated service identities, automated CI/CD, data contracts and alerting, cost budgets, fault-injection and concurrency tests.
