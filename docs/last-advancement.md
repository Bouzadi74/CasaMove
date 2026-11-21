# Last advancement — 21 November 2026

## Repository and handoff

- Updated `main` from GitHub to commit `d29582c`.
- Restored `README.md` to the version on `origin/main`. The previous local README additions were preserved in `stash@{0}`.
- Installed Saad's handoff bundle from the extracted files under `models/`. The installer placed the selected model, all three pipelines, and the Gold/Features tables in their expected locations.
- Verified the model bundle with Spark 3.5.1. The selected model is GBT from run `2ec889b70d774442aae33856d50e074e`. The documented test scores are RMSE `4.6125` and MAE `1.9043`.

## Batch prediction serving

Added a first serving milestone that scores a feature-table split and publishes predictions to Cassandra:

- `src/casamove/ml/contract.py` defines the shared inference input schema.
- `src/casamove/serving/batch_predictions.py` loads the selected `PipelineModel`, checks the input schema, zone/target keys and next-slot alignment, then writes predictions and model metadata to Cassandra.
- `scripts/ml-serve.ps1` builds the Spark image, starts the Spark/HDFS/Cassandra services, and runs the scoring job. It defaults to the held-out `test` split; `train`, `validation`, and `all` are also supported.
- `infra/compose.yaml` adds Cassandra 4.1.10. Its CQL port is bound to localhost (`127.0.0.1:9042`). Predictions are stored in `casamove.demand_predictions`, keyed by `(zone_id, target_slot_start)` so reruns upsert the same slots.
- Updated `docs/modelisation.md` and `docs/architecture.md` with the serving workflow and scope.

The batch run succeeded: **46,848 test predictions** were written and confirmed in Cassandra across all **16 zones**. The selected model is GBT. The job writes predictions and model metadata, not observed target values.

Run it again from the repository root:

```powershell
.\scripts\ml-serve.ps1 -Split test
docker compose -f .\infra\compose.yaml exec -T cassandra cqlsh -e `
  "SELECT COUNT(*) FROM casamove.demand_predictions;"
```

## Validation and current state

- `pytest -q tests`: 32 passed, 3 skipped (Spark-only tests skipped locally).
- Ruff, `docker compose config --quiet`, and `git diff --check` passed.
- Docker currently has the Spark/HDFS services and Cassandra running. Cassandra data is persisted in its Compose volume.
- Implementation changes are in the worktree and have not been committed. Local models/data remain outside Git; the local `.venv` is ignored.

## Remaining work

This is batch serving, not live inference. The next development stage is a Kafka-driven pipeline that builds completed-slot demand and rolling features, handles replays/late events, applies the selected model, and publishes forecasts. The Porto-to-Casablanca mapping remains an academic projection, not observed Casablanca taxi demand.
