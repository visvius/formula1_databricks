# Formula 1 Data Pipeline — Full Refresh

## Overview

This directory contains the initial iteration of the Formula 1 data engineering pipeline—an isolated **full-refresh baseline** built on **Databricks** using **PySpark**, **Delta Lake**, and **Unity Catalog**. 

Designed around the **Medallion Architecture (Bronze → Silver → Gold)**, this pipeline ingests, cleans, and models the entire historical dataset stored in the `landing` volume at once, overwriting the target Delta tables on every run.

## Architecture & Data Flow

<p align="center">
  <img src="../assets/full-refresh_architecture.png" alt="Full Refresh Pipeline Architecture" />
</p>

1. **Source / Landing:** All historical raw CSV and JSON files (`circuits`, `races`, `constructors`, `drivers`, `results`, `sprints`) reside in a Unity Catalog Volume.
2. **Bronze Layer (Full Ingestion):** Reads the full raw dataset from `Landing` volume as-is, attaches audit metadata (`source_file`, `ingestion_timestamp`), and overwrites the Bronze Delta tables.
3. **Silver Layer (Cleaning & Standardization):** Normalizes schemas and naming conventions, deduplicates records, and overwrites the Silver Delta tables.
4. **Gold Layer (Star Schema Modeling):** Transforms Silver tables into a Star Schema centered around `fact_session_results` linked to `dim_races`, `dim_constructors`, and `dim_drivers`.
5. **Analytics:** SQL views built on top of the Gold layer power Databricks AI/BI Dashboards for standings and all-time dominance metrics.

## Tech Stack

* **Platform & Compute:** Databricks
* **Storage & Governance:** Delta Lake, Unity Catalog
* **Data Processing:** PySpark, Spark SQL
* **Orchestration:** Databricks Jobs
* **Visualization:** Databricks AI/BI Dashboards
* **Version Control:** Git

## Data Modeling Strategy (Medallion Layers)

### Bronze Layer (Raw Ingestion)
* **Purpose:** Preserves the entire raw source dataset as-is in its original structure for auditability and reprocessing.
* **Key Operations:**
  * Reads the 6 CSV/JSON datasets (`circuits`, `races`, `constructors`, `drivers`, `results`, `sprints`) from the `landing` volume using the Spark DataFrame Reader API.
  * Attaches 2 ingestion metadata columns (`source_file`, `ingestion_timestamp`) to each table.
  * Performs full table overwrites into Bronze Delta tables.

<p align="center">
  <img src="/assets/bronze_raw.png" alt="Bronze Layer ER Diagram" width="600" />
</p>

### Silver Layer (Cleaned & Standardized)
* **Purpose:** Provides clean, formatted, and deduplicated entities with consistent `snake_case` naming ready for analytical modeling.
* **Key Operations:**
  * Standardizes column names to `snake_case` to maintain uniformity across tables.
  * Drops non-analytical columns such as `url`.
  * Deduplicates records and overwrites the Silver Delta tables.

<p align="center">
  <img src="/assets/silver.png" alt="Silver Layer ER Diagram" width="600" />
</p>

### Gold Layer (Star Schema Modeling)
* **Purpose:** Delivers an analytics-ready Star Schema (3 dimension tables and 1 fact table) optimized for BI queries, dashboarding, and season-over-season aggregations.
* **Key Operations:**
  * Removes columns not currently needed for analysis, including `ingestion_timestamp` and `source_file`.
  * **Unified Fact Table (`fact_session_results`):** Unions `results` and `sprints` (which share a similar schema in Silver) into a single table with `session_type` indicating `"RACE"` or `"SPRINT"`, and adds `is_win` and `is_podium` flags.
  * **Dimension Tables:**
    * **`dim_races`:** Combines complete contextual information about races with the necessary circuit (race track) details.
    * **`dim_constructors`:** Contains constructor details enriched with nationality information via the reference lookup table.
    * **`dim_drivers`:** Contains driver details including nationality.
  * **Reference Table (`ref_nationality_region`):** Acts as a lookup table mapping a nationality to its corresponding `nationality_region`.

<p align="center">
  <img src="/assets/gold.png" alt="Gold Layer Star Schema" width="600" />
</p>

## Workflow Orchestration

Unlike the incremental pipeline's stateful parent-child loop, the full-refresh baseline runs as a **single Databricks Job** that executes the Bronze → Silver → Gold Medallion layers end-to-end, processing independent table tasks in parallel.

<p align="center">
  <img src="../assets/full-refresh_job.png" alt="Full Refresh Job DAG" width="600" />
</p>

## Analytics & Dashboards

SQL views built on top of the Gold Star Schema power **Databricks AI/BI Dashboards**, tracking driver and constructor championship standings per season as well as the most dominant drivers and teams (constructors) of all time using a custom score calculated from championships won, race wins, and podium finishes.

| Driver Championship Standings | Dominant Teams of All Time |
| :---: | :---: |
| <img src="../assets/batch_driver_championship.png" alt="Full Refresh Driver Standings Dashboard" width="400" /> | <img src="../assets/batch_dominant_constructors.png" alt="Full Refresh Dominant Teams Dashboard" width="400" /> |

## Folder Structure

* `/00-common` — Shared configuration notebooks, Unity Catalog volume/schema paths, and reusable helper functions referenced via `%run`.
* `/01-bronze` — Full-load raw data ingestion notebooks reading from the `landing` volume and overwriting Bronze Delta tables.
* `/02-silver` — Cleaning, schema standardization, and deduplication notebooks writing to Silver Delta tables.
* `/03-gold` — Star Schema modeling notebooks building `fact_session_results`, `dim_races`, `dim_constructors`, and `dim_drivers`.
* `/04-analytics` — SQL view definitions powering the Databricks Dashboards.

## Setup & Execution

1. **Configure Unity Catalog Objects:** Ensure the target catalog, Medallion schemas (`bronze`, `silver`, `gold`), and a managed `landing` volume exist.
2. **Upload Full Dataset:** Copy the full historical raw dataset files from `../dataset` into the `landing` volume.
3. **Configure & Run the Databricks Job:** Create a Databricks Job pointing to the notebooks in `/01-bronze`, `/02-silver`, and `/03-gold` (matching the DAG above) and trigger a run to load all tables end-to-end.
4. **Explore Dashboards:** Execute the SQL view scripts in `/04-analytics` and refresh the linked Databricks Dashboards.
