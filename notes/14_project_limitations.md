# Scope and production readiness

- Synthetic data only; low test precision (5.54%) and recall (29.51%) make this unsuitable for real fraud decisions. No calibration or business-cost threshold optimization demonstrated.
- Known synthetic batches and full Gold refresh; no general late-arrival/CDC pipeline upstream. Inference and monitoring replay a pinned historical snapshot, not new live transactions.
- Single-node XGBoost on small data; no distributed training benchmark or serving endpoint.
- Separate per-table Delta snapshots; no cross-table atomic delivery. Manifest is a publication convention, not an enforced distributed transaction.
- Snowflake initial COPY is one snapshot; new deliveries require explicit business-key merge or snapshot replacement design. Row-count validation alone cannot establish full content equality.
- CDC is an isolated five-row lab; two sequential runs validated, not concurrent writes, fault injection or long-running stream retention.
- Manual orchestration between platforms; no verified separate training job, automated promotion or deployment bundle. Actual job export must be saved from workspace.
- Broad SYSADMIN task execution grant is a lab shortcut; production should use dedicated task and service roles. Guardrail exceptions require review and negative tests. Region difference can incur egress costs.
- Notebook environment versions were constrained, not fully locked in supplied source. Re-export actual working notebooks and record installed versions.
- No claim of production SLA, security certification, or real Visa data. Storage persists after compute shutdown; trial billing and auto-resume settings need review.
