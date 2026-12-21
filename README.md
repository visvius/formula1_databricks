# Formula 1 Data Pipeline (Databricks)

## Project Overview

An end-to-end **incremental batch data engineering pipeline** built on **Databricks** that ingests, cleans, models, and orchestrates Formula 1 racing data using **PySpark**, **Delta Lake**, and **Unity Catalog**. This project works with Formula 1 datasets covering drivers, constructors, circuits, races, sprint results, and race results. 

Designed around the **Medallion Architecture (Bronze → Silver → Gold)**, the pipeline processes race-by-race incoming data in the `landing` volume partitioned by `{year}-{race_number}` (e.g., `2025-01`) rather than rewriting entire tables on every run.

A stateful **parent-child job orchestration** tracks batch completion in a Delta batch-control table, automatically triggers on new file arrivals, handles out-of-order/late-arriving batches safely, and populates a curated **Star Schema** ready for BI analytics and dashboards.

### Architecture & Data Flow

![Incremental Pipeline Architecture](./assets/incremental_architecture.png)

1. **Source / Landing:** Raw CSV and JSON files for each race arrive in a Unity Catalog Volume partitioned by `{year}-{race_number}` folders (e.g., `2025-01`).
2. **Trigger & Batch Control:** A file-arrival trigger initiates the orchestration job, which scans the landing volume against the batch-control table, selects the next unprocessed `batch_id` in sorted order, and marks it `in-progress`.
3. **Child Job (Process Batch):** Invoked with the active `batch_id` to run the Medallion transformations:
   * **Bronze Layer (Ingestion):** Reads the batch's raw files as-is, attaches audit metadata (`source_file`, `ingestion_timestamp`, `batch_id`), and performs a batch-partitioned overwrite into Bronze Delta tables for idempotency.
   * **Silver Layer (Cleaning & Standardization):** Normalizes schemas and naming conventions, deduplicates records, and merges incoming rows into Silver Delta tables while filtering out older/stale batch data.
   * **Gold Layer (Star Schema Modeling):** Transforms Silver tables into a Star Schema, which includes `fact_results` linked to `dim_races`, `dim_constructors`, `dim_drivers`, and `ref_nationality_region`.
4. **Completion & Loop:** Once the child job succeeds, the control table status is updated to `complete` and the pipeline checks whether more unprocessed batches remain—re-invoking itself automatically until the backlog is cleared.
5. **Analytics:** Databricks AI/BI Dashboards query the Gold Star Schema (or stable views on top of it) to serve standings and dominance metrics.

### Key Highlights
* **Idempotent Incremental Loads:** Batch-partitioned Bronze overwrites and Silver/Gold merge logic prevent duplicate records on re-runs and discard older/stale batch data automatically.
* **Stateful Parent-Child Orchestration:** A Delta batch-control table tracks `in-progress` and `complete` states, dispatching unprocessed batches in sorted order with a self-invocation loop for multiple batch arrivals (`max_concurrent_runs = 1` on the Parent Job to guarantee sequential execution).
* **Separated Full-Refresh Baseline:** Maintains the historical full-load pipeline in a dedicated `./full_refresh` directory without interfering with the incremental DAG.
