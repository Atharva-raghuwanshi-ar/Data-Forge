
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task
from databricks import sql
import boto3
import os


GOLD_TABLES = [
    "dim_customers",
    "dim_employees",
    "dim_orders",
    "dim_products",
    "dim_stores",
    "fact_orders",
]

S3_REGION = "ap-southeast-2"


@dag(
    dag_id="walmart_gold_to_s3",
    description="Export and validate Databricks Gold tables in AWS S3",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["walmart", "databricks", "aws"],
)
def gold_to_s3_pipeline():

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    def export_gold_table(table_name: str):

        from export_gold_to_s3 import export_table

        connection = sql.connect(
            server_hostname=os.environ[
                "DATABRICKS_HOST"
            ].replace("https://", ""),
            http_path="/sql/1.0/warehouses/d95379181ea69136",
            access_token=os.environ["DATABRICKS_TOKEN"]
        )

        s3 = boto3.client(
            "s3",
            region_name=S3_REGION
        )

        try:
            cursor = connection.cursor()

            try:
                return export_table(
                    cursor,
                    s3,
                    table_name
                )
            finally:
                cursor.close()

        finally:
            connection.close()

    @task(
        retries=1,
        retry_delay=timedelta(minutes=2),
    )
    def verify_gold_exports():

        from verify_gold_s3 import verify_all_tables

        verify_all_tables()

    # Six parallel export tasks
    export_tasks = export_gold_table.expand(
        table_name=GOLD_TABLES
    )

    # Validation runs only after all six exports succeed
    validation = verify_gold_exports()

    export_tasks >> validation


gold_to_s3_pipeline()
