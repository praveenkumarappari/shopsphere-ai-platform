# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "shopsphere"
SCHEMA = "bronze"

RAW_PATH = "/Volumes/shopsphere/landing/raw_data"

# COMMAND ----------

datasets = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "inventory_events",
    "website_events",
    "support_tickets",
    "pipeline_runs",
    "data_assets",
    "asset_dependencies",
    "technical_documents"
]

print(f"Total datasets: {len(datasets)}")

files = {file.name for file in dbutils.fs.ls(RAW_PATH)}

missing = [
    name for name in datasets
    if f"{name}.parquet" not in files
]

assert not missing, f"Missing source files: {missing}"

print("All source files are available.")

# COMMAND ----------

def ingest_to_bronze(dataset_name):

    source_path = f"{RAW_PATH}/{dataset_name}.parquet"

    target_table = f"{CATALOG}.{SCHEMA}.{dataset_name}"

    # Read source data
    df = spark.read.parquet(source_path)

    source_count = df.count()

    assert source_count > 0, "Source dataset is empty"

    # Add ingestion metadata
    bronze_df = (
        df
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.lit(source_path))
        .withColumn("_source_system", F.lit("shopsphere_synthetic"))
    )

    # Write managed Delta table
    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    # Validate row count
    target_count = spark.table(target_table).count()

    assert source_count == target_count, "Row count mismatch"

    print(f"SUCCESS: {target_table} | {target_count:,} records")

    return (dataset_name, source_count, target_count, "SUCCESS")

# COMMAND ----------

customer_result = ingest_to_bronze("customers")

# COMMAND ----------

df_customers = spark.table("shopsphere.bronze.customers")

df_customers.printSchema()

display(df_customers.limit(10))

# COMMAND ----------

display(
    spark.sql("DESCRIBE DETAIL shopsphere.bronze.customers")
)

# COMMAND ----------

results = [
    (*customer_result, None)
]

for dataset in datasets:

    if dataset == "customers":
        continue

    try:
        result = ingest_to_bronze(dataset)
        results.append((*result, None))

    except Exception as e:
        print(f"FAILED: {dataset} | {str(e)}")

        results.append(
            (dataset, None, None, "FAILED", str(e))
        )

# COMMAND ----------

from uuid import uuid4

batch_id = str(uuid4())

audit_schema = """
    dataset_name STRING,
    source_count LONG,
    target_count LONG,
    status STRING,
    error_message STRING
"""

audit_df = (
    spark.createDataFrame(results, schema=audit_schema)
    .withColumn("batch_id", F.lit(batch_id))
    .withColumn("audit_timestamp", F.current_timestamp())
)

display(audit_df)

# COMMAND ----------

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS shopsphere.ops
""")

(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("shopsphere.ops.ingestion_audit")
)

# COMMAND ----------

spark.sql("""
    SHOW TABLES IN shopsphere.bronze
""").show(truncate=False)

# COMMAND ----------

display(
    audit_df.groupBy("status").count()
)

assert len(results) == 13

assert all(
    result[3] == "SUCCESS"
    for result in results
), "One or more datasets failed ingestion"

print("All 13 Bronze datasets ingested successfully!")

# COMMAND ----------

