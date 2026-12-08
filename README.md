\# Walmart End-to-End Data Engineering Pipeline



An end-to-end data engineering project demonstrating incremental data ingestion, lakehouse transformations, orchestration, and cloud data exports using Databricks, Delta Lake, dbt, Apache Airflow, and AWS S3.



\## Architecture



\*\*Neon PostgreSQL → Databricks → Delta Lake → dbt → Airflow → AWS S3\*\*



\### Technology Stack



\- \*\*Source database:\*\* Neon PostgreSQL

\- \*\*Processing:\*\* Databricks, PySpark

\- \*\*Storage:\*\* Delta Lake

\- \*\*Transformation:\*\* dbt Core, dbt-databricks

\- \*\*Orchestration:\*\* Apache Airflow

\- \*\*Cloud storage:\*\* AWS S3

\- \*\*Python tooling:\*\* Python, uv, Docker



\## Pipeline Workflow



\### 1. Incremental Data Ingestion



\- Extracts data from Neon PostgreSQL using JDBC.

\- Uses `updated\_timestamp` as the incremental cursor.

\- Maintains processing watermarks in a Delta control table.

\- Performs UPSERT operations using Delta Lake `MERGE`.

\- Uses primary keys to match existing records and insert new records.



\### 2. Medallion Architecture



Organizes data into multiple layers:



\- \*\*Bronze:\*\* Raw ingested data stored as Delta tables.

\- \*\*Silver Technical:\*\* Data cleaning, type casting, and technical transformations using dbt.

\- \*\*Silver Business:\*\* Business-oriented transformations and One Big Table (OBT).

\- \*\*Gold:\*\* Analytical fact and dimension models.



\### 3. Data Quality and Historical Tracking



\- Uses dbt tests to validate transformed data.

\- Implements dbt snapshots for historical tracking of dimension records.

\- Uses source freshness checks as part of the orchestration workflow.



\### 4. Workflow Orchestration



Apache Airflow coordinates the pipeline:



1\. Trigger Databricks ingestion job.

2\. Wait for ingestion completion.

3\. Run source freshness checks.

4\. Execute Silver transformations and tests.

5\. Build Gold models and snapshots.

6\. Trigger the Gold-to-S3 export workflow.

7\. Wait for the export workflow to complete.



\### 5. Gold-to-S3 Export



\- Connects to the Databricks SQL Warehouse.

\- Extracts Gold tables using the Databricks SQL Connector.

\- Converts query results into Parquet using PyArrow.

\- Uploads Parquet files to AWS S3 using Boto3.

\- Uses stable table-specific S3 paths and overwrites existing exports.



\### 6. Export Validation



\- Compares Databricks Gold row counts against exported Parquet row counts.

\- Validates all six exported tables.

\- Fails the export workflow when validation does not pass.



\## Gold Tables



| Table | Description |

|---|---|

| dim\_customers | Customer dimension |

| dim\_employees | Employee dimension |

| dim\_orders | Order dimension |

| dim\_products | Product dimension |

| dim\_stores | Store dimension |

| fact\_orders | Order-level fact data |



\## Repository Structure



```text

DBT\_Walmart/

├── airflow/

│   ├── dags/

│   ├── scripts/

│   ├── Dockerfile

│   ├── docker-compose.yaml

│   └── requirements.txt

├── src/

├── walmart\_project/

│   ├── models/

│   │   ├── silver\_t/

│   │   ├── silver\_b/

│   │   └── gold/

│   ├── macros/

│   ├── snapshots/

│   └── tests/

├── .gitignore

├── pyproject.toml

└── README.md

```



\## Configuration



Credentials and environment-specific configuration are intentionally excluded from version control.



Configure the required local environment variables and dbt profile separately before running the pipeline.



Never commit `.env`, `profiles.yml`, Databricks tokens, database passwords, or AWS credentials.



\## Running the Project



1\. Configure Neon PostgreSQL and Databricks connectivity.

2\. Configure the dbt profile locally.

3\. Configure the required Airflow environment variables.

4\. Start the Airflow services using Docker Compose.

5\. Trigger the main Airflow DAG.

6\. Monitor ingestion, transformations, exports, and validation in the Airflow UI.



\## Project Scope



This is a portfolio and hands-on learning project developed using a local Airflow Docker environment, Databricks, Neon PostgreSQL, and AWS S3. It demonstrates an end-to-end pipeline workflow; it is not presented as a production deployment.





