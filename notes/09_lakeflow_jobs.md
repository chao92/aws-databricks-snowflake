# Lakeflow Jobs — orchestration implementation notes

## Implemented workflow

Job: `fraud_data_inference_pipeline`.

```mermaid
graph LR
  B[03 Bronze] --> S[04 Silver] --> G[05 Gold] --> I[08 Inference] --> M[09 Monitoring]
```

- Serverless notebook tasks, workspace source.
- Job parameters observed in the UI: `model_version=1`, `score_split=test`.
- Manual execution for this lab; verify actual trigger and concurrency settings in exported job definition.
- The UI showed three immediate retries (four total attempts) for the Bronze task; other task policies should be verified from the export.
- User reported successful completion after dependency troubleshooting. Actual run ID, timings and task output not captured here.

## Incident: serverless environment initialization

Error: `ERROR_INVALID_REQUIREMENT`; the requirement parser rejected a literal quoted MLflow package specifier. The inference notebook environment also displayed quoted XGBoost and scikit-learn requirements.

Correct environment entries (one per dependency):

```text
mlflow>=3,<4
xgboost>=2.1,<4
scikit-learn>=1.5,<2
```

Keep the original version constraints for each notebook and any additional dependencies. Shell quoting in a `%pip install` cell is different from the plain requirement syntax used by an environment dependency entry. Remove surrounding quotes from the environment entries, apply the environment configuration, and avoid redundant notebook installation/restart cells when dependencies are managed by the environment. Repair failed runs rather than unnecessarily repeating successful upstream tasks. The user reported the workflow completed after troubleshooting; the exact repair history was not provided.

## Reproducibility and operations

- Export actual job settings as YAML or JSON and store under `workflows/` after redaction.
- Export updated source notebooks with environment configuration included where supported; preserve exact installed package versions separately if available.
- Save redacted DAG and successful run screenshots; record run ID privately, duration, task outcomes and retry configuration.
- Keep secrets, account identifiers, personal workspace paths and tokens out of public Git history.

## Scope and limitations

The workflow is an offline replay: Bronze/Silver use known synthetic batches; Gold is a full snapshot refresh; inference and monitoring use the training-linked Gold snapshot. It is not a live arbitrary-batch scoring service. Model training (07) is decoupled and can be orchestrated as a separate job; creation and successful execution of that second job have not been confirmed. Future work: dynamic batch discovery, incremental feature computation, current-snapshot scoring, delayed-label monitoring, service identity and deployment bundles.
