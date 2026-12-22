# Formula 1 Data Pipeline (Databricks)

## Overview

An end-to-end **incremental batch data engineering pipeline** built on **Databricks** that ingests, cleans, models, and orchestrates Formula 1 racing data using **PySpark**, **Delta Lake**, and **Unity Catalog**. This project works with Formula 1 datasets covering drivers, constructors, circuits, races, sprint results, and race results. 

Designed around the **Medallion Architecture (Bronze → Silver → Gold)**, the pipeline processes race-by-race incoming data in the `landing` volume partitioned by `{year}-{race_number}` (e.g., `2025-01`) rather than rewriting entire tables on every run.

A stateful **parent-child job orchestration** tracks batch completion in a Delta batch-control table, automatically triggers on new file arrivals, handles out-of-order/late-arriving batches safely, and populates a curated **Star Schema** ready for BI analytics and dashboards.

## Architecture & Data Flow

![Incremental Pipeline Architecture](./assets/incremental_architecture.png)

1. **Source / Landing:** Raw CSV and JSON files for each race arrive in a Unity Catalog Volume partitioned by `{year}-{race_number}` folders (e.g., `2025-01`).
2. **Trigger & Batch Control:** A file-arrival trigger initiates the orchestration job, which scans the landing volume against the batch-control table, selects the next unprocessed `batch_id` in sorted order, and marks it `in-progress`.
3. **Child Job (Process Batch):** Invoked with the active `batch_id` to run the Medallion transformations:
   * **Bronze Layer (Ingestion):** Reads the batch's raw files as-is, attaches audit metadata (`source_file`, `ingestion_timestamp`, `batch_id`), and performs a batch-partitioned overwrite into Bronze Delta tables for idempotency.
   * **Silver Layer (Cleaning & Standardization):** Normalizes schemas and naming conventions, deduplicates records, and merges incoming rows into Silver Delta tables while filtering out older/stale batch data.
   * **Gold Layer (Star Schema Modeling):** Transforms Silver tables into a Star Schema, which includes `fact_session_results` linked to `dim_races`, `dim_constructors`, and `dim_drivers`.
4. **Completion & Loop:** Once the child job succeeds, the control table status is updated to `complete` and the pipeline checks whether more unprocessed batches remain—re-invoking itself automatically until the backlog is cleared.
5. **Analytics:** Databricks AI/BI Dashboards query the Gold Star Schema (or stable views on top of it) to serve standings and dominance metrics.

### Key Highlights
* **Idempotent Incremental Loads:** Batch-partitioned Bronze overwrites and Silver/Gold merge logic prevent duplicate records on re-runs and discard older/stale batch data automatically.
* **Stateful Parent-Child Orchestration:** A Delta batch-control table tracks `in-progress` and `complete` states, dispatching unprocessed batches in sorted order with a self-invocation loop for multiple batch arrivals (`max_concurrent_runs = 1` on the Parent Job to guarantee sequential execution).
* **Separated Full-Refresh Baseline:** Maintains the historical full-load pipeline in a dedicated `./full_refresh` directory without interfering with the incremental DAG.

## Tech Stack

* **Platform & Compute:** Databricks (Serverless Compute & Workflows)
* **Storage & Governance:** Delta Lake, Unity Catalog (Managed Volumes & Schemas)
* **Data Processing:** PySpark, Spark SQL
* **Orchestration:** Databricks Jobs & Pipelines
* **Visualization:** Databricks AI/BI Dashboards
* **Version Control:** Git

## Data Modeling Strategy (Medallion Layers)

The pipeline transforms raw Formula 1 race data across three progressive Delta Lake layers:

### Bronze Layer (Raw Ingestion)
* **Purpose:** Preserves raw source data as-is in its original structure for auditability and safe reprocessing.
* **Key Operations:** Reads the 6 CSV/JSON datasets (`circuits`, `races`, `constructors`, `drivers`, `results`, `sprints`) for the active `batch_id` and performs batch-partitioned merges and overwrites into Bronze Delta tables for idempotency.

<p align="center">
  <img src="./assets/bronze_raw.png" alt="Bronze Layer ER Diagram" width="600" />
</p>

### Silver Layer (Cleaned & Standardized)
* **Purpose:** Provides clean, formatted, and deduplicated entities with consistent `snake_case` naming ready for analytical modeling.
* **Key Operations:**
  * Drops non-analytical `url` fields and renames columns for contextual clarity (e.g., `lat`/`lng` → `latitude`/`longitude`, `grid` → `grid_position`, `laps` → `completed_laps`, `number` → `car_number`, `position` → `final_position`, `positionText` → `final_position_text`).
  * Attaches audit lineage columns (`ingestion_timestamp`, `source_file`) to track data freshness and source.
  * Applies `MERGE INTO` logic to update existing records while discarding older/stale batch data.

<p align="center">
  <img src="./assets/silver.png" alt="Silver Layer ER Diagram" width="600" />
</p>

### Gold Layer (Star Schema Modeling)
* **Purpose:** Delivers an analytics-ready Star Schema optimized for BI queries, dashboarding, and season-over-season aggregations.
* **Key Operations:**
  * **Unified Fact Table (`fact_session_results`):** Combines Grand Prix (`results`) and Sprint (`sprints`) records into a single table distinguished by `session_type`, adding pre-computed performance flags (`is_win`, `is_podium`, `has_points`).
  * **Conformed Dimensions:** Joins `races` and `circuits` into `dim_races` (with circuit locality and country), and enriches `dim_constructors` and `dim_drivers` with a `nationality_region` attribute.

<p align="center">
  <img src="./assets/gold.png" alt="Gold Layer Star Schema" width="600" />
</p>

## Workflow Orchestration

The pipeline uses a **stateful parent-child orchestration pattern** in Databricks Workflows to process incoming `{year}-{race_number}` race batches sequentially, reliably, and idempotently.

### Parent Orchestration Job

<p align="center">
  <img src="./assets/incremental_parent_job.png" alt="Parent Job DAG" />
</p>

* **File Arrival Trigger:** Automatically kicks off when new `{year}-{race_number}` batch folders land in the `landing` Unity Catalog Volume.
* **Batch Discovery & Control Table:** Scans the landing volume against a Delta batch-control table to identify unprocessed batches, selects the next `batch_id` in sorted order, and marks it `in-progress` in the batch-control table.
* **Sequential Execution (`max_concurrent_runs = 1`):** Ensures batches are processed strictly in chronological order without race conditions on Silver/Gold merges.
* **Self-Invocation Loop:** After the Child Job succeeds, the control table updates the batch status to `complete` and checks whether more unprocessed batches remain, re-invoking itself automatically until the backlog is cleared.

#### Batch Control Table (State Tracking)
To keep orchestration decoupled from transformation logic, a Delta control table records the lifecycle of each batch. Any lingering `in-progress` entries from interrupted runs are cleared when a new batch check runs, while successful runs are marked `complete`.

<p align="center">
  <img src="./assets/batch_control_table.png" alt="Batch Control Table" width="700"  />
</p>

### Child Transformation Job

<p align="center">
  <img src="./assets/incremental_child_job.png" alt="Child Job DAG" width="600" />
</p>

Invoked by the Parent Job with the active `p_batch_id` parameter, the Child Job executes the Medallion layers (Bronze → Silver → Gold) documented in **Data Modeling Strategy** above, running independent table tasks in parallel.

## Analytics & Dashboards

SQL views built on top of the Gold Star Schema (`fact_session_results`, `dim_races`, `dim_constructors`, and `dim_drivers`) power **Databricks Dashboards**, tracking driver and constructor championship standings per season as well as the most dominant drivers and teams of all time using a custom score calculated from championships won, race wins, and podium finishes.

| Driver Championship Standings | Dominant Teams of All Time |
| :---: | :---: |
| <img src="./assets/incremental_driver_championship.png" alt="Driver Championship Standings Dashboard" width="400" /> | <img src="./assets/incremental_dominant_constructors.png" alt="Dominant Teams of All Time Dashboard" width="400" /> |

## Repository Structure

The following directories are organized by pipeline stage and responsibility:

* `/00-common`
  Contains shared configuration notebooks, Unity Catalog volume/schema paths, and reusable helper functions referenced across layers via `%run`.
* `/01-bronze`
  Handles incremental raw data ingestion from the `landing` volume into Bronze Delta tables. Attaches audit metadata (`source_file`, `ingestion_timestamp`, `batch_id`) and performs batch-partitioned writes and overwrites for idempotency.
* `/02-silver`
  Contains cleaning, schema standardization, deduplication, and `MERGE INTO` logic that filters out older/stale batch data before updating Silver Delta tables.
* `/03-gold`
  Houses the Star Schema modeling notebooks that transform Silver data into `fact_session_results` linked to `dim_races`, `dim_constructors`, and `dim_drivers`.
* `/04-analytics`
  Contains SQL view definitions for driver standings, constructor standings, and dominance metrics used by the Databricks Dashboards.
* `/05-orchestration`
  Holds the batch-control table scripts, next-batch discovery logic for the `landing` volume, state tracking (`in-progress` / `complete`), and self-invocation loop notebooks powering the Parent Job.
* `/full_refresh`
  Contains the initial iteration of this project—an isolated full-load baseline pipeline with its own [`README.md`](./full_refresh/README.md) documenting its DAG, architecture, and execution flow (processes and overwrites the entire volume at once).
* `/assets`
  Stores the architecture diagrams, job DAG screenshots, ER diagrams, and dashboard captures referenced in this README.
* `/dataset`
  Contains both the full-load dataset and the partitioned incremental race batches (`{year}-{race_number}` folders with `circuits.csv`, `races.csv`, `constructors.json`, `drivers.json`, `results.json`, and `sprints.json`) used in the `landing` volume.


## Setup & Execution

1. **Configure Unity Catalog Objects:** Create the target catalog, Medallion schemas (`bronze`, `silver`, `gold`), and a managed `landing` volume for incoming batches of data.
2. **Initialize the Batch Control Table:** Run the setup notebook inside `/05-orchestration` to create the Delta control table before the first trigger.
3. **Upload a Race Batch:** Drop a `{year}-{race_number}` folder (e.g., `2025-01`) containing the 6 raw source files (`circuits.csv`, `races.csv`, `constructors.json`, `drivers.json`, `results.json`, `sprints.json`) into the `landing` volume.
4. **Configure Databricks Jobs:**
   * Create the **Child Transformation Job** with the `p_batch_id` job parameter pointing to the notebooks in `/01-bronze`, `/02-silver`, and `/03-gold`.
   * Create the **Parent Orchestration Job** pointing to `/05-orchestration`, set `max_concurrent_runs = 1`, and attach a **File Arrival Trigger** monitoring the `landing` volume.
5. **Run & Monitor:** Once triggered, the Parent Job discovers, processes, and logs each queued batch in sorted order, updating the Gold tables and downstream Databricks Dashboards.
