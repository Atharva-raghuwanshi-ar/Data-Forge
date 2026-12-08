
import os
from databricks import sql

connection = sql.connect(
    server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", ""),
    http_path="/sql/1.0/warehouses/d95379181ea69136",
    access_token=os.environ["DATABRICKS_TOKEN"]
)

cursor = connection.cursor()

cursor.execute("""
    SELECT *
    FROM walmart.gold.fact_orders
    LIMIT 5
""")

rows = cursor.fetchall()

print("Columns:", [column[0] for column in cursor.description])
print("Rows retrieved:", len(rows))

for row in rows:
    print(row)

cursor.close()
connection.close()
