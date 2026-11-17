# CasaMove Agent Context

This guidance applies to the entire repository.

## Project objective

- Build a seven-week academic Big Data pipeline that predicts taxi-trip demand for each of Casablanca's 16 arrondissements 30 minutes ahead.
- Use Porto Taxi Trajectories as the single trip-event source. Spatially map its origins to Casablanca for the academic scenario; never claim the trips were observed in Casablanca.
- Use HCP RGPH 2024 and Morocco Communes/OpenStreetMap for static zone metadata. Weather is optional and must be retained only if it improves validation results.

## Fixed data and ML decisions

- One event is a trip start. Event ID is `TRIP_ID`; event time is `TIMESTAMP`; origin is the first coordinate in `POLYLINE`.
- Drop invalid `MISSING_DATA` rows and empty/short trajectories; report every rejection rate.
- Build a complete 30-minute zone-time grid, including zero-demand slots.
- Target: `demand_next_30min`, the next slot's observed trip-start count.
- Use chronological splits only. Fit transformations on training data only and prevent future leakage in lag/rolling features.
- Compare two naive baselines with Linear Regression, Random Forest Regressor, and GBT Regressor. Report RMSE and MAE globally and per zone.

## Engineering conventions

- Python package code lives under `src/casamove`; tests mirror it under `tests`.
- Keep raw data immutable. Write successive outputs to `bronze`, `silver`, `gold`, and `features`.
- Do not commit datasets, checkpoints, models, logs, secrets, or generated outputs.
- Use English for identifiers and code; use French for academic deliverables and user-facing project documentation.
- Centralize settings in `config/casamove.yaml` and environment variables. Never hard-code local absolute paths.
- Prefer small idempotent jobs with explicit inputs and outputs. Add tests for schemas, time splitting, aggregation, and leakage prevention.

## Intended platform

- Kafka ingestion, HDFS/Parquet storage, Spark SQL batch processing, Spark ML training, Spark Structured Streaming inference, Cassandra serving, and optional Grafana dashboards.
- Required cluster target: one Spark master, two workers, one HDFS NameNode, two DataNodes, HDFS replication factor 2.

## Before changing a decision

- Read the versioned decisions in `docs/decisions.md`. If available locally, also consult the Step 0 validation document in `output/docx`; `output/` is intentionally excluded from Git.
- Record material scope, data, target, split, or architecture changes in `docs/decisions.md`.

