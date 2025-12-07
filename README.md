# F1 Data Engineering Pipeline — Airflow, Databricks, ADLS  
Modern Medallion Architecture (Bronze/Silver/Gold) Using Python Wheel Jobs

This project implements a complete Formula 1 data engineering pipeline using Azure Data Lake Storage (ADLS), Databricks, and Apache Airflow.  
The system follows the Medallion Architecture and executes transformations through Databricks Python wheel jobs for reproducibility and maintainability.

---

## 1. Overview

The pipeline is structured using the Medallion Architecture:

Raw (ADLS)
↓
Bronze: ingestion & normalization
↓
Silver: validated business tables (incremental merge)
↓
Gold: analytics models & historical rankings

Orchestration is handled by Airflow through a simple linear DAG:

wait_for_raw → bronze_job → silver_job → gold_job


A PythonSensor validates data availability in ADLS before triggering downstream layers.

---

## 2. Data Lake Structure

bronze/
raw/<dataset>/<file_date>/
processed/<dataset>/<file_date>/

silver/
master/race_results/ (Delta)

gold/
driver_standings/
constructor_standings/
historical_driver_ranking/
historical_constructor_ranking/




This structure supports incremental ingestion and efficient partition pruning.

---

## 3. Datasets Ingested

### Static datasets
- drivers  
- constructors  
- circuits  
- races  

### Incremental datasets
- results  
- lap_times  
- pit_stops  
- qualifying  

In total, eight datasets are processed through all layers.

---

## 4. Metadata Strategy

A consistent metadata model is used across layers.

### Bronze
Bronze is append-only:
- `ingest_date`  
- `ingest_ts`  

No updated timestamp is used here because Bronze never modifies historical data.

### Silver
Silver handles controlled updates using merge semantics:
- `silver_created_at` — set only when a row is inserted  
- `silver_updated_at` — updated only when a row is modified during a MERGE  

These fields are applied at write/merge time, not inside the dataframe, ensuring idempotency and preventing incorrect metadata propagation.

### Gold
Gold follows the same pattern:
- `gold_created_at`  
- `gold_updated_at`  

---

## 5. Why `file_date` Is Used

`file_date` identifies raw ingestion for each dataset. It enables:

- incremental reads  
- reproducible backfills  
- deterministic partitioning  
- simple orchestration across Airflow and Databricks  

Bronze uses `file_date` for discovering raw input; Silver and Gold use it as a runtime parameter for incremental logic.

---

## 6. Bronze Layer

Bronze ingests and lightly normalizes raw files:

- type casting  
- null checks on primary keys  
- duplicate detection  
- basic schema enforcement  
- partitioned Delta writes  

Bronze does not enforce business rules; it prepares clean inputs for Silver.

---

## 7. Silver Layer

Silver is the core business layer producing the consolidated `race_results` table.

### Steps

#### 1. Validation

- required primary keys  
- duplicate logical rows  
- domain validation (positions, laps, status, etc.)

#### 2. Joins

- results + drivers + constructors + circuits + races  
- explicit aliasing to avoid ambiguity  
- transformations applied after joining for clarity

#### 3. Incremental MERGE

merge_condition =
                    tgt.race_id = src.race_id AND
                    tgt.driver_id = src.driver_id AND
                    tgt.team = src.team AND
                    tgt.grid = src.grid AND
                    tgt.race_position = src.race_position


Merge semantics:
- inserted rows → set `silver_created_at` & `silver_updated_at`  
- updated rows → update only `silver_updated_at`  

#### 4. Optimization
Executed only when the merge produces changes:
- `OPTIMIZE`  
- `ZORDER` on `race_year` and `driver_id`  

---

## 8. Handling Historical Duplicates (1950s Data)

The official F1 dataset contains special cases in early seasons:
- shared cars  
- mid-race constructor changes  
- multiple entries for the same driver in a single race  

To avoid removing legitimate historical records, the project defines a uniqueness key:

`race_id, driver_id, constructor_id, position, grid`



Duplicates outside this combination are treated as data-quality issues.

---

## 9. Gold Layer

Gold produces analytical and historical tables:

- driver standings per season  
- constructor standings per season  
- all-time driver ranking  
- all-time constructor ranking  

### Scoring Model

A unified “classic” 10 → 1 scoring model is used to ensure consistent ranking across eras with differing FIA point systems.

### Technical Processing

- merge-based updates with `gold_updated_at`  
- optimized Delta tables with Z-ORDER  
- partitioning when applicable  

---

## 10. Airflow Orchestration

### ADLS Sensor

Checks for all required raw datasets:
bronze/raw/<dataset>/<file_date>

vbnet


Implemented using `adlfs` with Shared Key authentication.

### Databricks Operators

Each layer is executed through:

DatabricksRunNowOperator

with:

`--file_date = {{ ds }}`



### Logging

Airflow logs record:
- ADLS sensor checks  
- missing datasets  
- triggered job IDs  
- execution parameters and dates  

Databricks logs contain row counts, merge metrics, and optimization details.

---

## 11. Testing

A minimal but professional test suite is included:
- unit test for the ADLS sensor logic  
- configuration/path tests for `f1_config`  
- smoke tests ensuring correct route building  

This keeps the project lightweight while demonstrating engineering discipline.

---

## 12. Running Locally (Astro CLI)

Start Airflow:

bash

`astro dev start`

Trigger the pipeline:

bash

`airflow dags trigger f1_pipeline`

Databricks credentials and job IDs are configured via Airflow Connections and Variables.

## 13. Future Improvements

-Potential enhancements beyond the MVP:

-TaskGroups for Silver subtasks (validation, join, merge, optimize)

-Branching to skip Gold if Silver detects no changes

-Data quality framework (e.g., Great Expectations)

-Unity Catalog integration

-Dashboarding (Power BI / Databricks SQL)

-Lineage tracking with OpenLineage

## 14. Project Status

-Fully functional end-to-end pipeline

-Clean Medallion Architecture

-Incremental merging implemented correctly

-ADLS sensor working with adlfs

-Python wheel jobs in Databricks

-Lightweight test suite and clear logging

The project represents a realistic, production-inspired data engineering workflow ready for portfolio use.