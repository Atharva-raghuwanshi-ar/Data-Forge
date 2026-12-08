
import os
import tempfile

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from databricks import sql


# ---------------- CONFIGURATION ----------------

BUCKET_NAME = "walmartatharva"
S3_REGION = "ap-southeast-2"
BATCH_SIZE = 10000

GOLD_TABLES = [
    "dim_customers",
    "dim_employees",
    "dim_orders",
    "dim_products",
    "dim_stores",
    "fact_orders",
]


# ---------------- EXPORT FUNCTION ----------------

def export_table(cursor, s3, table_name):

    print(f"\nStarting export: {table_name}")

    cursor.execute(f"""
        SELECT *
        FROM walmart.gold.{table_name}
    """)

    columns = [column[0] for column in cursor.description]

    fd, temp_path = tempfile.mkstemp(suffix=".parquet")
    os.close(fd)

    writer = None
    arrow_schema = None
    total_rows = 0

    try:

        # Fetch records in batches
        while True:

            rows = cursor.fetchmany(BATCH_SIZE)

            if not rows:
                break

            records = [
                dict(zip(columns, row))
                for row in rows
            ]

            if writer is None:

                arrow_table = pa.Table.from_pylist(records)
                arrow_schema = arrow_table.schema

                writer = pq.ParquetWriter(
                    temp_path,
                    arrow_schema,
                    compression="snappy"
                )

            else:

                arrow_table = pa.Table.from_pylist(
                    records,
                    schema=arrow_schema
                )

            writer.write_table(arrow_table)
            total_rows += len(rows)

            print(
                f"{table_name}: {total_rows} rows processed"
            )

        if writer is not None:
            writer.close()
            writer = None

        if total_rows == 0:
            raise ValueError(
                f"{table_name} returned zero rows. "
                "Previous S3 export has been preserved."
            )

        # Fixed S3 key: same destination on every run
        s3_key = f"gold/{table_name}/{table_name}.parquet"

        # Upload only after the complete Parquet file is ready
        s3.upload_file(
            temp_path,
            BUCKET_NAME,
            s3_key
        )

        print(f"Successfully exported: {table_name}")
        print(f"Rows: {total_rows}")
        print(f"Destination: s3://{BUCKET_NAME}/{s3_key}")

        return {
            "table": table_name,
            "status": "SUCCESS",
            "rows": total_rows,
            "s3_key": s3_key
        }

    finally:

        if writer is not None:
            writer.close()

        if os.path.exists(temp_path):
            os.remove(temp_path)


# ---------------- MAIN FUNCTION ----------------

def main():

    print("Starting Gold-to-S3 export")

    # Databricks SQL connection
    connection = sql.connect(
        server_hostname=os.environ[
            "DATABRICKS_HOST"
        ].replace("https://", ""),
        http_path="/sql/1.0/warehouses/d95379181ea69136",
        access_token=os.environ["DATABRICKS_TOKEN"]
    )

    # AWS S3 connection
    s3 = boto3.client(
        "s3",
        region_name=S3_REGION
    )

    results = []

    try:

        cursor = connection.cursor()

        try:

            for table_name in GOLD_TABLES:

                try:

                    result = export_table(
                        cursor,
                        s3,
                        table_name
                    )

                    results.append(result)

                except Exception as error:

                    print(f"FAILED: {table_name}: {error}")

                    results.append({
                        "table": table_name,
                        "status": "FAILED",
                        "error": str(error)
                    })

        finally:
            cursor.close()

    finally:
        connection.close()

    # Final summary
    print("\n========== EXPORT SUMMARY ==========")

    for result in results:
        print(
            f"{result['table']}: "
            f"{result['status']} "
            f"{result.get('rows', '')}"
        )

    failed = [
        result for result in results
        if result["status"] == "FAILED"
    ]

    print(f"\nSuccessful: {len(results) - len(failed)}")
    print(f"Failed: {len(failed)}")

    if failed:
        raise RuntimeError(
            f"{len(failed)} table export(s) failed."
        )

    print("\nAll Gold tables exported successfully!")


if __name__ == "__main__":
    main()
