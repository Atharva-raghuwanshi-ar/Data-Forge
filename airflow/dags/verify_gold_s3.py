
import os
import tempfile

import boto3
import pyarrow.parquet as pq
from databricks import sql


BUCKET_NAME = "walmartatharva"
S3_REGION = "ap-southeast-2"
WAREHOUSE_ID = "d95379181ea69136"

GOLD_TABLES = [
    "dim_customers",
    "dim_employees",
    "dim_orders",
    "dim_products",
    "dim_stores",
    "fact_orders",
]


def verify_all_tables():

    connection = sql.connect(
        server_hostname=os.environ[
            "DATABRICKS_HOST"
        ].replace("https://", ""),
        http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
        access_token=os.environ["DATABRICKS_TOKEN"]
    )

    s3 = boto3.client(
        "s3",
        region_name=S3_REGION
    )

    results = []

    try:
        cursor = connection.cursor()

        try:
            for table_name in GOLD_TABLES:

                print(f"\nVerifying {table_name}")

                cursor.execute(
                    f"SELECT COUNT(*) FROM walmart.gold.{table_name}"
                )

                databricks_count = cursor.fetchone()[0]

                s3_key = (
                    f"gold/{table_name}/{table_name}.parquet"
                )

                fd, temp_path = tempfile.mkstemp(
                    suffix=".parquet"
                )
                os.close(fd)

                try:
                    s3.download_file(
                        BUCKET_NAME,
                        s3_key,
                        temp_path
                    )

                    parquet_file = pq.ParquetFile(temp_path)

                    s3_count = parquet_file.metadata.num_rows

                finally:
                    if os.path.exists(temp_path):
                        os.remove(temp_path)

                status = (
                    "PASS"
                    if databricks_count == s3_count
                    else "MISMATCH"
                )

                print(f"Databricks rows: {databricks_count}")
                print(f"S3 Parquet rows: {s3_count}")
                print(f"Status: {status}")

                results.append({
                    "table": table_name,
                    "databricks_count": databricks_count,
                    "s3_count": s3_count,
                    "status": status
                })

        finally:
            cursor.close()

    finally:
        connection.close()

    print("\n========== VALIDATION SUMMARY ==========")

    for result in results:
        print(
            f"{result['table']}: {result['status']}"
        )

    failed = [
        result for result in results
        if result["status"] != "PASS"
    ]

    print(f"\nPassed: {len(results) - len(failed)}")
    print(f"Failed: {len(failed)}")

    if failed:
        raise ValueError(
            "Gold-to-S3 validation failed. "
            "Check the mismatched tables."
        )

    print("\nAll six Gold tables passed validation!")


if __name__ == "__main__":
    verify_all_tables()
