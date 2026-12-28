# Databricks notebook source
# MAGIC %md
# MAGIC **Import libraries and define configuration**

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from uuid import uuid4

CATALOG = "shopsphere"

BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
QUARANTINE = f"{CATALOG}.quarantine"
OPS = f"{CATALOG}.ops"

BATCH_ID = str(uuid4())

print("Batch ID:", BATCH_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC **Create the quarantine schema**

# COMMAND ----------

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {QUARANTINE}
""")

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {OPS}
""")

print("Required schemas are ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Define dataset primary keys**

# COMMAND ----------

dataset_config = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
    "shipments": "shipment_id",
    "inventory_events": "event_id",
    "website_events": "event_id",
    "support_tickets": "ticket_id",
    "data_assets": "asset_id",
    "asset_dependencies": "dependency_id",
    "pipeline_runs": "run_id",
    "technical_documents": "document_id"
}

for dataset, primary_key in dataset_config.items():

    df = spark.table(f"{BRONZE}.{dataset}")

    assert primary_key in df.columns, (
        f"{dataset}: missing primary key {primary_key}"
    )

    print(f"{dataset} | {primary_key} | VERIFIED")

# COMMAND ----------

# MAGIC %md
# MAGIC **Define foreign key relationships**

# COMMAND ----------

foreign_keys = {
    "orders": [
        ("customer_id", "customers", "customer_id")
    ],

    "order_items": [
        ("order_id", "orders", "order_id"),
        ("product_id", "products", "product_id")
    ],

    "payments": [
        ("order_id", "orders", "order_id")
    ],

    "shipments": [
        ("order_id", "orders", "order_id")
    ],

    "inventory_events": [
        ("product_id", "products", "product_id")
    ],

    "website_events": [
        ("customer_id", "customers", "customer_id"),
        ("product_id", "products", "product_id")
    ],

    "support_tickets": [
        ("customer_id", "customers", "customer_id"),
        ("order_id", "orders", "order_id")
    ],

    "asset_dependencies": [
        ("upstream_asset_id", "data_assets", "asset_id"),
        ("downstream_asset_id", "data_assets", "asset_id")
    ],

    "pipeline_runs": [
        ("pipeline_id", "data_assets", "asset_id")
    ],

    "technical_documents": [
        ("asset_id", "data_assets", "asset_id")
    ]
}

print("Foreign key configuration ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Define business validation rules**

# COMMAND ----------

def get_business_rules(dataset):

    rules = {
        "customers": [
            (
                F.col("country").isin("DE", "NL"),
                "INVALID_COUNTRY"
            ),
            (
                F.col("registration_date").isNotNull(),
                "MISSING_REGISTRATION_DATE"
            )
        ],

        "products": [
            (
                F.col("initial_stock") >= 0,
                "NEGATIVE_INITIAL_STOCK"
            ),
            (
                F.col("launch_date").isNotNull(),
                "MISSING_LAUNCH_DATE"
            )
        ],

        "orders": [
            (
                F.col("order_status").isin(
                    "Completed", "Cancelled", "Pending"
                ),
                "INVALID_ORDER_STATUS"
            ),
            (
                F.col("order_date").isNotNull(),
                "MISSING_ORDER_DATE"
            )
        ],

        "order_items": [
            (
                F.col("quantity") > 0,
                "INVALID_QUANTITY"
            ),
            (
                F.col("line_total") >= 0,
                "INVALID_LINE_TOTAL"
            )
        ],

        "payments": [
            (
                F.col("payment_status").isin(
                    "Success", "Failed",
                    "Refunded", "Pending"
                ),
                "INVALID_PAYMENT_STATUS"
            )
        ],

        "shipments": [
            (
                F.col("actual_delivery_date")
                >= F.col("shipping_date"),
                "INVALID_DELIVERY_DATE"
            ),
            (
                F.col("delay_days") >= 0,
                "INVALID_DELAY"
            )
        ],

        "inventory_events": [
            (
                F.col("stock_after_event") >= 0,
                "NEGATIVE_STOCK"
            )
        ],

        "website_events": [
            (
                F.col("event_type").isin(
                    "PRODUCT_VIEW",
                    "SEARCH",
                    "ADD_TO_CART",
                    "CHECKOUT",
                    "PURCHASE"
                ),
                "INVALID_EVENT_TYPE"
            ),
            (
                F.col("event_timestamp").isNotNull(),
                "MISSING_EVENT_TIMESTAMP"
            )
        ],

        "support_tickets": [
            (
                F.col("resolved_at") >= F.col("created_at"),
                "INVALID_RESOLUTION_DATE"
            ),
            (
                F.col("satisfaction_score").between(1, 5),
                "INVALID_SATISFACTION_SCORE"
            )
        ],

        "pipeline_runs": [
            (
                F.col("status").isin("Success", "Failed"),
                "INVALID_PIPELINE_STATUS"
            ),
            (
                F.col("end_time") > F.col("start_time"),
                "INVALID_EXECUTION_TIME"
            )
        ],

        "asset_dependencies": [
            (
                F.col("upstream_asset_id")
                != F.col("downstream_asset_id"),
                "SELF_DEPENDENCY"
            )
        ],

        "technical_documents": [
            (
                F.length(F.trim(F.col("content"))) > 0,
                "EMPTY_DOCUMENT"
            )
        ]
    }

    return rules.get(dataset, [])

# COMMAND ----------

# MAGIC %md
# MAGIC Reusable Silver transformation framework
# MAGIC Implement the transformation engine

# COMMAND ----------

def transform_to_silver(dataset):

    primary_key = dataset_config[dataset]

    df = spark.table(f"{BRONZE}.{dataset}")

    source_count = df.count()

    # --------------------------------------------------
    # 1. Standardize identifier columns
    # --------------------------------------------------

    for column in df.columns:

        if column.endswith("_id"):

            df = df.withColumn(
                column,
                F.trim(F.col(column).cast("string"))
            )

    # --------------------------------------------------
    # 2. Primary key validation
    # --------------------------------------------------

    df = df.withColumn(
        "_pk_count",
        F.count("*").over(
            Window.partitionBy(primary_key)
        )
    )

    checks = [
        (
            F.col(primary_key).isNotNull()
            & (F.length(F.col(primary_key)) > 0),
            "MISSING_PRIMARY_KEY"
        ),
        (
            F.col("_pk_count") == 1,
            "DUPLICATE_PRIMARY_KEY"
        )
    ]

    # --------------------------------------------------
    # 3. Foreign key validation
    # --------------------------------------------------

    reference_columns = []

    for i, (child_key, parent_table, parent_key) in enumerate(
        foreign_keys.get(dataset, [])
    ):

        reference_name = f"_reference_{i}"

        parent_df = (
            spark.table(f"{SILVER}.{parent_table}")
            .select(
                F.col(parent_key).alias(reference_name)
            )
        )

        df = df.join(
            parent_df,
            df[child_key] == parent_df[reference_name],
            "left"
        )

        checks.append(
            (
                F.col(reference_name).isNotNull(),
                f"INVALID_FOREIGN_KEY_{child_key}"
            )
        )

        reference_columns.append(reference_name)

    # --------------------------------------------------
    # 4. Apply business rules
    # --------------------------------------------------

    checks.extend(get_business_rules(dataset))

    error_expressions = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(error_message)
        )

        for condition, error_message in checks
    ]

    df = df.withColumn(
        "_dq_errors",
        F.filter(
            F.array(*error_expressions),
            lambda error: error.isNotNull()
        )
    )

    df = df.drop("_pk_count", *reference_columns)

    # --------------------------------------------------
    # 5. Separate valid and invalid records
    # --------------------------------------------------

    valid_df = (
        df.filter(F.size("_dq_errors") == 0)
        .drop("_dq_errors")
        .withColumn(
            "_silver_timestamp",
            F.current_timestamp()
        )
    )

    rejected_df = (
        df.filter(F.size("_dq_errors") > 0)
        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )
    )

    valid_count = valid_df.count()

    rejected_count = rejected_df.count()

    # --------------------------------------------------
    # 6. Reconcile record counts
    # --------------------------------------------------

    assert source_count == valid_count + rejected_count, (
        f"Record reconciliation failed for {dataset}"
    )

    # --------------------------------------------------
    # 7. Write valid records to Silver
    # --------------------------------------------------

    (
        valid_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{SILVER}.{dataset}")
    )

    # --------------------------------------------------
    # 8. Write rejected records to Quarantine
    # --------------------------------------------------

    (
        rejected_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{QUARANTINE}.{dataset}")
    )

    print(
        f"{dataset} | "
        f"Source: {source_count:,} | "
        f"Valid: {valid_count:,} | "
        f"Rejected: {rejected_count:,}"
    )

    return (
        dataset,
        source_count,
        valid_count,
        rejected_count
    )

# COMMAND ----------

# MAGIC %md
# MAGIC **Execute Silver transformations**

# COMMAND ----------

silver_results = []

for dataset in dataset_config:

    result = transform_to_silver(dataset)

    silver_results.append(result)

print("\nAll Silver transformations completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Data quality audit
# MAGIC and Generate audit summary**

# COMMAND ----------

audit_schema = """
    dataset_name STRING,
    source_count LONG,
    valid_count LONG,
    rejected_count LONG
"""

quality_audit = (
    spark.createDataFrame(
        silver_results,
        schema=audit_schema
    )
    .withColumn(
        "batch_id",
        F.lit(BATCH_ID)
    )
    .withColumn(
        "audit_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "quality_percentage",
        F.when(
            F.col("source_count") > 0,
            F.round(
                F.col("valid_count")
                / F.col("source_count") * 100,
                2
            )
        )
    )
)

display(quality_audit)

# COMMAND ----------

# MAGIC %md
# MAGIC **Persist audit logs**

# COMMAND ----------

(
    quality_audit.write
    .format("delta")
    .mode("append")
    .saveAsTable(
        "shopsphere.ops.data_quality_audit"
    )
)

print("Data quality audit saved.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Validate Silver and quarantine tables
# MAGIC and Verify created tables**

# COMMAND ----------

spark.sql("""
    SHOW TABLES IN shopsphere.silver
""").show(truncate=False)

spark.sql("""
    SHOW TABLES IN shopsphere.quarantine
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Overall data quality statistics**

# COMMAND ----------

display(
    quality_audit.agg(
        F.sum("source_count").alias(
            "total_source_records"
        ),
        F.sum("valid_count").alias(
            "total_valid_records"
        ),
        F.sum("rejected_count").alias(
            "total_rejected_records"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Investigate rejected records**

# COMMAND ----------

rejected_datasets = (
    quality_audit
    .filter(F.col("rejected_count") > 0)
    .select("dataset_name")
    .collect()
)

if not rejected_datasets:

    print("No rejected records found.")

else:

    for row in rejected_datasets:

        print(f"Rejected records: {row.dataset_name}")

        display(
            spark.table(
                f"{QUARANTINE}.{row.dataset_name}"
            ).limit(10)
        )

# COMMAND ----------

