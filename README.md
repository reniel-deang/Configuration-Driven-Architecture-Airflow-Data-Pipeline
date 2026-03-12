# Configuration-Driven Architecture – Airflow Data Pipeline

## Overview

This repository contains a modular **ETL data pipeline built using Apache Airflow**.
The pipeline processes datasets and orchestrates SQL workloads that interact with **Google BigQuery**, **Google Cloud Storage**, and validation against CloudSQL systems.

The pipeline follows a **configuration-driven architecture** where DAG behavior and runtime parameters are defined through YAML configuration files. This design allows pipelines to be reusable, scalable, and easier to maintain.

The architecture is currently **under development and continuously improving**.

---

# Pipeline Architecture

The pipeline is orchestrated by **Apache Airflow**, which executes a series of modular tasks responsible for configuration loading, environment setup, data extraction, and KPI validation.

### Execution Flow

```
Configuration Load
        │
        ▼
GCP Authentication
        │
        ▼
Date Range Generation
        │
        ▼
Granularity Builder
        │
        ▼
BigQuery Temporary Table Creation
        │
        ▼
KPI Extraction
        │
        ▼
KPI Validation (CloudSQL)
```

---

# Airflow DAG Flow

```
setgcpConfig
      │
      ▼
yearmonth_Get
      │
      ▼
granularityChecker
      │
      ▼
createbqtemporaryTable
      │
      ▼
fetchdistinctkpiIDs
      │
      ▼
validatekpitoCloudsql
```

Each component represents an Airflow task executed sequentially.

---

# Repository Structure

```
BQ_GCS_OKR
│
├── config/
│   ├── example.yml
│
├── env/
│   └── .env
│
├── inputs/
│
├── logs/
│   └── example.log
│
├── modules/
│
│   ├── database/
│
│   ├── gcp/
│   │   └── gcpUtilities.py
│
│   ├── sql/
│   │   └── sqlUtilities.py
│
│   ├── utils/
│   │   ├── cliUtilities.py
│   │   ├── configLoader.py
│   │   ├── dateUtilities.py
│   │   └── envLoader.py
│
│   └── validations/
│       ├── granularityChecker.py
│       └── validationUtilities.py
│
├── profiles/
│
├── scripts/
│
├── sql/
│   └── example.sql
│
├── exampledag1.py
├── exampledag2.py
├── exampledag3.py
│
├── debug.py
├── .gitignore
└── README.md
```

---

# Core Components

## DAG Layer

Located in:

```
root
```

Responsibilities:

* Task orchestration
* Scheduling
* Dependency management
* Error handling
* Retry configuration

Each DAG defines a pipeline workflow that executes a series of modular tasks.

---

# Configuration Layer

Pipeline configuration is defined using YAML files.

Location:

```
config/
```

Example configuration:

```
config/example.yml
```

Typical configuration parameters include:

```
dag_name
dag_description
dag_schedule
pipelinename
gcsAccount
gcsprojectID
granularity
```

Example YAML snippet:

```
pipelinename: MTTR_BB_PIPELINE

gcsAccount: service-account@project.iam.gserviceaccount.com
gcsprojectID: project-id

dag_schedule: "0 6 * * *"
```

Using configuration files allows pipelines to run without modifying DAG code.

---

# Date Utilities

Location:

```
modules/utils/dateUtilities.py
```

Responsible for generating dynamic date ranges used by the pipeline.

Functions include:

* `yearmonth_Get()` – returns previous completed month
* `weekrange_Get()` – returns last week date range

These values are used to parameterize SQL queries.

---

# GCP Utilities

Location:

```
modules/gcp/gcpUtilities.py
```

Handles integration with **Google Cloud Platform** services.

Responsibilities:

* setting GCP project and account
* executing BigQuery queries
* creating temporary tables
* retrieving KPI identifiers
* validating data against CloudSQL

Key functions:

```
setgcpConfig()
createbqtemporaryTable()
fetchdistinctkpiIDs()
validatekpitoCloudsql()
```

---

# Granularity Engine

Location:

```
modules/validations/granularityChecker.py
```

This module dynamically generates pipeline artifacts based on the configured data granularity.

Supported granularities:

```
daily
weekly
monthly
```

The module builds the following resources dynamically:

```
TEMP_TABLE
GCS_FILE
MYSQL_TABLE
```

This enables a single pipeline implementation to support multiple data aggregation levels.

---

# Logging

Logging is implemented using a custom logger.

Location:

```
NAI_setup/macros/logger.py
```

Logs capture the following information:

* pipeline initialization
* configuration loading
* validation results
* SQL execution status
* runtime errors

Log files are stored in:

```
logs/
```

Example:

```
logs/MTTR_BB.log
```

---

# Environment Configuration

Environment variables are stored in:

```
env/.env
```

Example:

```
ENVIRONMENT=dev
GCP_PROJECT=project-id
AIRFLOW_HOME=/apps/airflow
```

Environment variables allow the pipeline to run across different environments.

---

# Running the Pipeline

## Start Airflow Services

```
airflow scheduler
airflow webserver
```

Access Airflow UI:

```
http://localhost:8080
```

---

## Trigger DAG Manually

```
airflow dags trigger mttr_bb
```

---

## Local Debugging

You can run local tests using:

```
python debug.py
```

---

# Development Workflow

Recommended development process:

```
create feature branch
        │
        ▼
develop and test locally
        │
        ▼
submit pull request
        │
        ▼
code review
        │
        ▼
merge to main branch
```

---

# Best Practices Implemented

This repository follows common **data engineering best practices**:

* modular DAG architecture
* configuration-driven pipelines
* separation of orchestration and business logic
* reusable utility modules
* validation before data processing
* structured logging for observability

---

# Future Improvements

The pipeline architecture is currently evolving. Planned improvements include:

* automated data quality checks
* CI/CD integration
* pipeline alerting and monitoring
* schema validation
* unit testing for pipeline modules
* automated DAG generation

---

# Maintainer

Reniel Deang
Data / DevOps Engineer
