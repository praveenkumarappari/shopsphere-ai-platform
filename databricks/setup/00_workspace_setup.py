# Databricks notebook source
spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("""
    SELECT current_catalog(), current_schema()
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
    CREATE CATALOG IF NOT EXISTS shopsphere
    COMMENT 'ShopSphere E-commerce Data and AI Platform'
""")

# COMMAND ----------

schemas = ["landing", "bronze", "silver", "gold", "ml"]

for schema in schemas:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS shopsphere.{schema}")
    print(f"Schema ready: shopsphere.{schema}")

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS shopsphere.landing.raw_data
    COMMENT 'Synthetic e-commerce source files'
""")

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN shopsphere").show(truncate=False)

spark.sql("SHOW VOLUMES IN shopsphere.landing").show(truncate=False)

# COMMAND ----------

RAW_PATH = "/Volumes/shopsphere/landing/raw_data/"

files = dbutils.fs.ls(RAW_PATH)

for file in files:
    print(f"{file.name} | {file.size:,} bytes")

print(f"\nTotal files: {len(files)}")

# COMMAND ----------

