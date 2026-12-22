# Spotify End-to-End Data Engineering Pipeline on AWS

An end-to-end, Spotify-inspired data engineering project that extracts structured listening data from PostgreSQL, lands it in Amazon S3, processes incremental batches with Python and pandas, organizes data into Bronze, Silver, and Gold layers, and prepares analytical data for PostgreSQL and Power BI.

> **Implementation note:** The current pipeline includes Python-based ingestion, S3 storage, incremental loading with watermarks, historical backfill to Bronze, simulated event ingestion, pandas-based Silver/Gold transformations, separate tested PySpark utilities, Gold datasets, a PostgreSQL analytics schema, Power BI, and basic GitHub Actions CI. Docker and Kubernetes with Minikube are planned extensions and are not yet implemented.

---

## Table of contents

- [1. Project overview](#1-project-overview)
- [2. Problem statement](#2-problem-statement)
- [3. Architecture](#3-architecture)
- [4. Technology stack](#4-technology-stack)
- [5. Data lake and Medallion Architecture](#5-data-lake-and-medallion-architecture)
- [6. Incremental ingestion and watermarks](#6-incremental-ingestion-and-watermarks)
- [7. Historical backfill](#7-historical-backfill)
- [8. Simulated real-time ingestion](#8-simulated-real-time-ingestion)
- [9. Separate PySpark utilities](#9-pyspark-transformations)
- [10. Metadata management](#10-metadata-management)
- [11. Pipeline execution](#11-pipeline-execution)
- [12. Data warehouse and star schema](#12-data-warehouse-and-star-schema)
- [13. Power BI analytics](#13-power-bi-analytics)
- [14. Continuous integration](#14-continuous-integration)
- [15. Planned Docker and Kubernetes extension](#15-planned-docker-and-kubernetes-extension)
- [16. Repository structure](#16-repository-structure)
- [17. Current implementation status](#17-current-implementation-status)
- [18. Limitations and future improvements](#18-limitations-and-future-improvements)

---

## 1. Project overview

Music-streaming platforms generate data about users, artists, tracks, and listening activity. This project builds a data pipeline around a Spotify-like dataset to demonstrate how structured source data can be ingested, stored, transformed, modelled, and exposed for analytics.

The pipeline uses PostgreSQL as its source, Python and pandas for extraction and transformation, and Amazon S3 as the data lake. The current Silver and Gold scripts use pandas. Separate reusable PySpark utilities are included and tested locally, but they are not the transformation engine used by the main pipeline. Processed datasets are organized into Bronze, Silver, and Gold layers. Analytical data is also loaded into a PostgreSQL schema designed around fact and dimension tables, which is consumed by a Power BI report.

The project demonstrates several practical data engineering concepts:

- Timestamp-based incremental ingestion and watermark tracking.
- Separate historical backfill ingestion.
- Simulated event/batch ingestion.
- Medallion Architecture on Amazon S3.
- Reusable PySpark utilities tested separately from the main pandas pipeline.
- Metadata/configuration files.
- Dimensional modelling with a star-schema-style analytics model.
- Basic CI checks using GitHub Actions.

## 2. Problem statement

Repeatedly extracting and processing an entire source dataset is inefficient as data grows. A practical pipeline should identify new or updated records, preserve raw extracts, clean inconsistent data, support historical recovery, and publish structured datasets for analysis.

This project addresses those requirements with a staged pipeline:

1. Extract source records from PostgreSQL.
2. Identify new or updated records using timestamp watermarks.
3. Store extracted files in Amazon S3.
4. Merge and deduplicate incremental batches with pandas in the Silver layer.
5. create analytical datasets in the Gold layer.
6. Load structured data into PostgreSQL analytics tables.
7. Connect Power BI to the analytical database.

## 3. Architecture

### Current implemented data flow

```mermaid
flowchart LR
    A[(PostgreSQL<br/>Source tables)] --> B[Python ingestion]
    B --> C[(Amazon S3<br/>Bronze)]
    C --> D[Python / pandas Silver processing]
    D --> E[(Amazon S3<br/>Silver)]
    E --> F[Python / pandas Gold transformations]
    F --> G[(Amazon S3<br/>Gold datasets)]
    G --> H[(PostgreSQL<br/>Analytics schema)]
    H --> I[Power BI dashboard]

    M[JSON metadata<br/>config + watermarks] -.-> B
    J[GitHub Actions<br/>basic CI checks] -.-> B
```

### Ingestion paths

- **Incremental path:** PostgreSQL → Python → S3 `Bronze/incremental/`.
- **Backfill path:** PostgreSQL → `backfill.py` → S3 `Bronze/backfill/`.
- **Simulated event path:** `realtime_stream.py` → S3 `Bronze/realtime/`.

The backfill and simulated event paths currently land files in Bronze. They should not be interpreted as fully integrated streaming or automatic historical reprocessing through every downstream layer.

## 4. Technology stack

| Technology | Role in this project |
|---|---|
| Python | Source extraction, ingestion scripts, backfill, event simulation, and pipeline utilities |
| PostgreSQL | Source database and analytical destination |
| Amazon S3 | Object storage for Bronze, Silver, and Gold datasets |
| AWS CLI / Boto3 | AWS access and S3 file operations |
| pandas | Main Silver and Gold data transformations |\n| Apache Spark / PySpark | Separate reusable transformation utilities and tests |
| JSON | Incremental settings, pipeline configuration, and watermark state |
| Power BI | Analytical dashboards |
| Git and GitHub | Source control and project hosting |
| GitHub Actions | Python syntax and JSON configuration validation |
| Docker *(planned)* | Packaging application code and dependencies into container images |
| Kubernetes / Minikube *(planned)* | Running and scheduling containerized pipeline tasks locally |

## 5. Data lake and Medallion Architecture

The project uses a three-layer Medallion Architecture to separate raw, cleaned, and analytical data.

### Bronze — raw ingested data

The Bronze layer stores source extracts in Amazon S3. It keeps ingestion paths separate for incremental files, historical backfill files, and simulated event batches.

Example logical layout:

```text
Bronze/
├── incremental/
│   ├── dimuser/
│   ├── dimartist/
│   ├── dimtrack/
│   └── factstream/
├── backfill/
│   └── factstream/
└── realtime/
```

**Why:** Keeping raw extracts separate from transformations makes it easier to trace ingestion and reprocess source files.

### Silver — cleaned and standardized data

The main `transform_silver.py` script uses pandas to read incremental CSV batches from Bronze, combine them with existing Silver data, remove rows without primary keys, sort by timestamp, and retain the latest record per primary key. Separately, `spark_utils.py` contains reusable PySpark utilities for:

- Standardizing column names.
- Removing duplicate records.
- Dropping completely empty rows.
- Standardizing text values.
- Adding a processing timestamp.

**Why:** The Silver layer provides a more consistent dataset for downstream transformations.

### Gold — analytical datasets

The Gold layer contains datasets prepared for analytical use:

```text
Gold/
├── listening_analytics.csv
├── user_analytics.csv
└── track_analytics.csv
```

These datasets separate listening activity, user-oriented analysis, and track-oriented analysis.

**Why:** Business intelligence tools and analytical queries can consume curated datasets more easily than raw source extracts.

## 6. Incremental ingestion and watermarks

### What is incremental loading?

Incremental loading extracts only records that are new or have changed since a previous successful extraction, rather than extracting the complete source table every time.

For example, if a source table contains 10,000 records and only 10 have changed, an incremental process aims to extract those changed records instead of all 10,000.

### Implementation

The ingestion logic is in `upload_to_s3.py`. It uses:

- `metadata/incremental_config.json` for table-level incremental extraction settings.
- `metadata/watermarks/watermark.json` to track the last processed timestamp for each configured table.

At a high level, the process is:

1. Read the table configuration and saved watermark.
2. Query the source table for records newer than the saved watermark.
3. Write the extracted records to a file.
4. Upload the file to the relevant S3 Bronze incremental path.
5. Update the watermark after the upload succeeds.

The current timestamp filter uses a `>` comparison against the saved watermark.

### Validation performed

The initial extraction was tested with the project dataset:

| Source table | Initial extracted records |
|---|---:|
| `dimuser` | 500 |
| `dimartist` | 500 |
| `dimtrack` | 500 |
| `factstream` | 1,000 |

An update to a `dimuser` record was then made in PostgreSQL. The next incremental execution detected and extracted the changed record.

### Important limitation

A timestamp-only watermark using `>` can miss records when multiple rows share the exact same timestamp at the boundary. A stronger design would use a compound watermark such as `(updated_at, primary_key)`, or another reliable change-data-capture mechanism. Watermark persistence should also be made durable and coordinated with downstream processing for production use.

## 7. Historical backfill

**Backfilling** means extracting historical records for a selected period, usually to recover missing data or reprocess an older date range.

The project includes `backfill.py`. It:

1. Accepts a start date and end date.
2. Queries historical `factstream` records in that range.
3. Writes the extracted records to a CSV file.
4. Uploads the file to a separate S3 backfill location.

Example path:

```text
Bronze/backfill/factstream/2025-09-27_to_2025-10-07.csv
```

A test over the available historical data extracted 1,000 records for the selected range.

**Current scope:** Backfill files are uploaded to Bronze. Automatic merging of these files into Silver and Gold is a future improvement.

## 8. Simulated real-time ingestion

The project includes `realtime_stream.py`, which simulates Spotify-like listening events.

Current simulation behaviour:

- Generates five events per batch.
- Generates a new batch every five seconds.
- Writes each batch as a JSON file.
- Uploads the files to `Bronze/realtime/`.

This demonstrates an event-ingestion pattern and a separate landing path for event data.

**Scope clarification:** This is a local Python simulation. It does not connect to Spotify's production systems and does not use Kafka, Kinesis, or a production streaming platform.

## 9. Separate PySpark utilities

The project includes reusable Spark utilities in:

- `spark_utils.py`
- `test_spark_utils.py`

| Utility | Purpose |
|---|---|
| `clean_column_names` | Normalizes column names |
| `remove_duplicates` | Removes duplicate records |
| `drop_empty_rows` | Removes completely empty rows |
| `add_processed_timestamp` | Adds a processing timestamp |
| `standardize_text` | Standardizes text fields |

The utilities were tested in the configured local PySpark environment.

**Execution scope:** PySpark currently runs in the configured local environment. A distributed Spark cluster has not been deployed as part of this project.

## 10. Metadata management

Metadata is information that describes how the pipeline should operate or what processing state it has reached. It is separate from the actual business records.

The project contains three JSON metadata/configuration files:

| File | Purpose |
|---|---|
| `metadata/incremental_config.json` | Stores incremental extraction settings for source tables |
| `metadata/watermarks/watermark.json` | Stores the last processed timestamp for each table |
| `metadata/pipeline_config.json` | Stores pipeline-related configuration |

The incremental ingestion code currently uses `incremental_config.json` and the watermark file. `pipeline_config.json` has been created, but the complete pipeline execution is not yet fully driven by this configuration.

This is therefore **partially metadata-driven**, rather than a fully metadata-driven orchestration framework.

## 11. Pipeline execution

The project includes:

- `run_pipeline.py`
- `dynamic_pipeline.py`

These provide a common entry point and a starting structure for running pipeline tasks.

The current dynamic pipeline reads the pipeline name/configuration, while the task sequence is still hardcoded in the script. The configured task sequence includes incremental upload, Silver transformation, and Gold transformation.

A future improvement is to define task names, dependencies, parameters, and execution order entirely through metadata.

## 12. Data warehouse and star schema

After transformation, the project loads data into a PostgreSQL `analytics` schema.

The schema includes:

| Table | Role |
|---|---|
| `fact_stream` | Central listening activity fact table |
| `dim_user` | User attributes |
| `dim_artist` | Artist attributes |
| `dim_track` | Track attributes |
| `dim_date` | Calendar/date attributes |

The fact table links listening activity to user, track, and date dimensions. The track dimension references the artist dimension.

This model supports analytical questions such as:

- How many listening records are present?
- Which users have the most listening activity?
- Which tracks are most frequently played?
- How does listening activity vary by date?
- Which artists are associated with popular tracks?

### Verified project table counts

| Table | Rows |
|---|---:|
| `dim_user` | 500 |
| `dim_artist` | 500 |
| `dim_track` | 500 |
| `dim_date` | 365 |
| `fact_stream` | 1,000 |

These counts describe the current test dataset, not a production-scale Spotify dataset.

## 13. Power BI analytics

The Power BI report is `Spotify_Streaming_Analytics.pbix`.

It connects to the PostgreSQL analytics database and presents the curated data through visual reports. The report is organized around:

- Listening analytics.
- User analytics.
- Track analytics.

The objective is to make processed listening data easier to explore and interpret.

## 14. Continuous integration

The project contains a GitHub Actions workflow:

```text
.github/workflows/ci.yml
```

The workflow is configured for pushes and pull requests targeting the `main` branch. It performs:

1. Python syntax validation using `compileall`.
2. JSON parsing/validation for selected pipeline, incremental, and watermark configuration files.

This is a basic **Continuous Integration (CI)** workflow. It helps catch syntax and configuration errors during code changes.

It is not a complete CI/CD deployment pipeline: it does not currently build and publish Docker images or deploy workloads to Kubernetes or AWS.

## 15. Planned Docker and Kubernetes extension

This section describes planned work, not functionality already deployed.

### Docker

**Docker** packages application code and its dependencies into a container image. The plan is to package the existing Python ingestion and transformation tasks so they can run in a consistent environment.

### Kubernetes

**Kubernetes** is a container orchestration platform. It manages the execution and lifecycle of containerized workloads.

The plan is to use Kubernetes to run containerized pipeline tasks as managed workloads. The current main transformations use Python and pandas; the separate PySpark utilities can be packaged and run as a distinct workload if integrated later.

### Minikube

**Minikube** runs a local Kubernetes cluster for development and learning. It is selected for this extension so Kubernetes concepts can be tested locally without provisioning a managed Kubernetes service such as Amazon EKS.

### Planned Kubernetes resources

| Kubernetes resource | Intended use |
|---|---|
| Pod | Runs a containerized task |
| Job | Runs a task to completion, such as ingestion or transformation |
| CronJob | Starts scheduled Jobs, such as periodic incremental ingestion |
| ConfigMap | Supplies non-sensitive configuration |
| Secret | Supplies sensitive configuration such as credentials |

Potential task separation:

- Incremental ingestion Job.
- Silver transformation Job.
- Gold transformation Job.
- Historical backfill Job.
- CronJob for scheduled incremental ingestion.

The implementation will need secure credential handling, idempotent writes, appropriate task dependencies, and careful watermark updates. Kubernetes retries alone do not guarantee exactly-once processing.

## 16. Repository structure

The following is a representative structure of the project. Keep it aligned with the actual files in the repository when publishing:

```text
Spotify_Data_Engineering/
├── upload_to_s3.py
├── backfill.py
├── realtime_stream.py
├── transform_silver.py
├── transform_gold.py
├── spark_utils.py
├── test_spark_utils.py
├── run_pipeline.py
├── dynamic_pipeline.py
│
├── metadata/
│   ├── incremental_config.json
│   ├── pipeline_config.json
│   └── watermarks/
│       └── watermark.json
│
├── sql/
│   ├── create_star_schema.sql
│   ├── load_star_schema.sql
│   ├── spotify_initial_load.sql
│   └── spotify_incremental_load.sql
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── Spotify_Streaming_Analytics.pbix
└── README.md
```

## 17. Current implementation status

| Feature | Status |
|---|---|
| PostgreSQL source database | Implemented |
| Python-based ingestion | Implemented |
| Amazon S3 Bronze storage | Implemented |
| Timestamp-based incremental loading | Implemented and tested |
| Watermark tracking | Implemented |
| Historical backfill to Bronze | Implemented and tested |
| Simulated event ingestion to Bronze | Implemented |
| PySpark cleaning utilities (separate from main pipeline) | Implemented and tested |
| Silver and Gold transformations | Implemented |
| JSON metadata/configuration | Implemented, partially used by execution |
| PostgreSQL analytics schema | Implemented and loaded |
| Power BI report | Created |
| GitHub Actions basic CI | Configured |
| Docker images | Planned |
| Minikube cluster | Planned |
| Kubernetes Jobs and CronJobs | Planned |
| Automated Kubernetes deployment | Not implemented |

## 18. Limitations and future improvements

The project is a learning and portfolio implementation using a bounded dataset. The following improvements would make it more robust:

1. Replace timestamp-only watermarks with a compound watermark or CDC approach.
2. Make watermark updates atomic with successful ingestion and downstream processing.
3. Process only newly arrived Bronze files in Silver rather than rereading all historical incremental batches.
4. Integrate backfill files automatically into Silver and Gold.
5. Make task definitions and dependencies fully metadata-driven.
6. Add broader automated tests for ingestion, transformations, and data quality.
7. Improve structured logging, monitoring, and failure notifications.
8. Implement Docker images and Minikube Jobs/CronJobs.
9. Add a real streaming platform only if the project requires production-style event streaming.
10. Consider cloud deployment and managed orchestration after validating the local implementation.

---

## Summary

This project demonstrates an end-to-end data engineering workflow using PostgreSQL, Python, pandas, Amazon S3, separate PySpark utilities, and Power BI. Its implemented features include incremental ingestion with watermarks, historical backfill to Bronze, simulated event ingestion, Medallion Architecture, reusable Spark utilities, analytical data modelling, and basic GitHub Actions CI.

The next planned extension is to containerize the existing pipeline and use Docker with Minikube-based Kubernetes Jobs and CronJobs to manage local task execution.
