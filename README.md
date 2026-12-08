# 🚀 DataForge
### End-to-End Data Engineering Pipeline

**Building an end-to-end lakehouse pipeline — from incremental ingestion to cloud-based analytical data exports.**

DataForge is a hands-on data engineering project built around **Neon PostgreSQL, Databricks, PySpark, Delta Lake, dbt, Apache Airflow, and AWS S3**.

It demonstrates how raw operational data can be ingested incrementally, transformed through a medallion architecture, orchestrated, and delivered as analytics-ready Parquet datasets.

---

## 🛠️ Tech Stack

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?style=for-the-badge&logo=delta&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS%20S3-569A31?style=for-the-badge&logo=amazons3&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)

---

## 🏗️ Architecture

```mermaid
flowchart TD
    A["Neon PostgreSQL<br/>Source Database"] --> B["Databricks + PySpark<br/>JDBC Incremental Ingestion"]
    B --> C["Delta Lake<br/>Bronze Layer"]
    C --> D["dbt<br/>Silver Technical"]
    D --> E["dbt<br/>Silver Business"]
    E --> F["dbt<br/>Gold Layer"]
    F --> G["Databricks SQL Warehouse"]
    G --> H["PyArrow + Boto3"]
    H --> I["AWS S3<br/>Parquet Exports"]

    J["Apache Airflow"] -.-> B
    J -.-> D
    J -.-> E
    J -.-> F
    J -.-> H
    J -.-> I
```

---

## 📸 Pipeline Execution Evidence

### 1. Apache Airflow — Pipeline Orchestration

**Main DAG — End-to-End Orchestration**

![Main Airflow DAG](docs/screenshots/airflow-main-dag.png)

**Gold-to-S3 Export DAG**

![Gold to S3 Export](docs/screenshots/airflow-s3-export.png)

**Airflow DAG Overview**

![Airflow DAG Overview](docs/screenshots/airflow-dag-overview.png)

### 2. Databricks — Data Ingestion and Lakehouse

**Incremental Ingestion Job Runs**

![Databricks Ingestion Job](docs/screenshots/databricks-ingestion-job-runs.png)

**Bronze Layer — Raw Ingested Tables**

![Databricks Bronze Tables](docs/screenshots/databricks-bronze-tables.png)

**Gold Layer — Analytical Tables**

![Databricks Gold Tables](docs/screenshots/databricks-gold-tables.png)

**Neon-to-Bronze Incremental Ingestion Notebook**

![Databricks Notebook Execution](docs/screenshots/databricks-notebook-execution.png)

### 3. AWS S3 — Gold Data Exports

**Gold Export Structure in S3**

![AWS S3 Gold Exports](docs/screenshots/aws-s3-gold-exports.png)

**Parquet Files in S3**

![AWS S3 Parquet Details](docs/screenshots/aws-s3-parquet-details.png)


---

## ⚙️ Pipeline Workflow

### 1. Incremental Data Ingestion

**Neon PostgreSQL → Databricks → Delta Lake**

- Extracts source data using JDBC.
- Uses `updated_timestamp` as the incremental cursor.
- Maintains processing watermarks in a Delta control table.
- Implements idempotent ingestion using primary keys and Delta Lake `MERGE`.
- Performs UPSERT operations using `whenMatchedUpdateAll()` and `whenNotMatchedInsertAll()`.

### 2. Medallion Architecture

| Layer | Implementation | Purpose |
|---|---|---|
| 🥉 Bronze | Delta Lake | Raw ingested source data |
| 🥈 Silver Technical | dbt | Cleaning, type casting and technical transformations |
| 🥈 Silver Business | dbt | Business transformations and One Big Table (OBT) |
| 🥇 Gold | dbt | Analytical fact and dimension models |

### 3. Data Quality & Historical Tracking

- Implements dbt data tests for transformation validation.
- Uses dbt snapshots to maintain historical dimension records.
- Executes source freshness checks during orchestration.

### 4. Workflow Orchestration

**Apache Airflow coordinates the end-to-end pipeline.**

1. Trigger the Databricks ingestion job.
2. Monitor ingestion until completion.
3. Execute source freshness checks.
4. Run Silver Technical transformations and tests.
5. Run Silver Business transformations and tests.
6. Build Gold models and snapshots.
7. Trigger the Gold-to-S3 export DAG.
8. Wait for export completion.

### 5. Gold-to-S3 Data Export

- Connects to the Databricks SQL Warehouse using the Databricks SQL Connector.
- Extracts Gold datasets.
- Converts query results into Parquet using PyArrow.
- Uploads Parquet files to AWS S3 using Boto3.
- Uses stable table-specific S3 paths and overwrites existing exports.

### 6. Export Validation

**Data consistency is verified after export.**

- Compares Databricks Gold row counts against S3 Parquet row counts.
- Validates all six exported tables.
- Fails the export workflow if validation does not pass.

---

## 📊 Gold Data Models

The Gold layer contains six analytical datasets:

| Model | Description |
|---|---|
| `dim_customers` | Customer dimension |
| `dim_employees` | Employee dimension |
| `dim_orders` | Order dimension |
| `dim_products` | Product dimension |
| `dim_stores` | Store dimension |
| `fact_orders` | Order-level fact dataset |

---

## 📁 Repository Structure

```text
Data-Forge/
│
├── airflow/
│   ├── dags/
│   │   ├── orchestrate.py
│   │   ├── gold_to_s3_dag.py
│   │   ├── export_gold_to_s3.py
│   │   └── verify_gold_s3.py
│   │
│   ├── scripts/
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   └── requirements.txt
│
├── walmart_project/
│   ├── models/
│   │   ├── silver_t/
│   │   ├── silver_b/
│   │   └── gold/
│   │
│   ├── macros/
│   ├── snapshots/
│   └── tests/
│
├── src/
├── pyproject.toml
├── uv.lock
└── README.md
```

---

## 🔐 Configuration & Setup

Credentials and environment-specific configuration are excluded from version control.

Before running the project, configure:

- Neon PostgreSQL connection details.
- Databricks workspace host and access token.
- Databricks SQL Warehouse connection details.
- AWS access credentials and region.
- Local dbt profile.
- Airflow environment variables.

**Never commit `.env`, `profiles.yml`, Databricks tokens, database passwords, or AWS credentials.**

### Running Locally

1. Configure the required database, Databricks, and AWS connections.
2. Configure the local dbt profile.
3. Set up the Airflow environment variables.
4. Start the Airflow services using Docker Compose.
5. Trigger the main Airflow DAG.
6. Monitor ingestion, transformations, exports, and validation through the Airflow UI.

---

## 🎯 Project Highlights

- Incremental ingestion with watermark-based processing.
- Idempotent data loading using Delta Lake MERGE.
- Medallion architecture implementation.
- dbt transformations, tests, and snapshots.
- Multi-DAG orchestration using Apache Airflow.
- Databricks-to-S3 Parquet exports.
- Automated row-count validation.

---

## 📌 Project Scope

DataForge is a portfolio and hands-on engineering project developed using a local Airflow Docker environment, Databricks, Neon PostgreSQL, and AWS S3.

It demonstrates an end-to-end data engineering workflow and is not presented as a production deployment.

---

**Built with curiosity, engineered with data.** ⚡
