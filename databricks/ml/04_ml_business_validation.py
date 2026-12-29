# Databricks notebook source
feature_columns = {
    "customer_id",
    "as_of_date",
    "country",
    "tenure_days",
    "orders_180d",
    "orders_90d",
    "orders_30d",
    "days_since_last_order",
    "website_events_90d",
    "carts_90d",
    "latest_order_feature_date",
    "latest_website_feature_timestamp"
}

label_columns = {
    "customer_id",
    "as_of_date",
    "label_window_end",
    "churn_label"
}

feature_candidates = []
label_candidates = []

for schema in ["ml", "gold"]:
    for table in spark.sql(
        f"SHOW TABLES IN shopsphere.{schema}"
    ).collect():

        if table.isTemporary:
            continue

        name = f"shopsphere.{schema}.{table.tableName}"
        columns = set(spark.table(name).columns)

        if feature_columns.issubset(columns):
            feature_candidates.append(name)

        if label_columns.issubset(columns):
            label_candidates.append(name)

print("Feature candidates:", feature_candidates)
print("Label candidates:", label_candidates)

assert len(feature_candidates) == 1, "Check feature table candidates"
assert len(label_candidates) == 1, "Check label table candidates"

FEATURE_TABLE = feature_candidates[0]
LABEL_TABLE = label_candidates[0]

print("Churn features:", FEATURE_TABLE)
print("Churn labels:", LABEL_TABLE)

spark.table(FEATURE_TABLE).createOrReplaceTempView(
    "churn_features_validation"
)

spark.table(LABEL_TABLE).createOrReplaceTempView(
    "churn_labels_validation"
)

# COMMAND ----------

display(spark.sql("""
    SELECT
        'Churn features' AS dataset,
        COUNT(*) AS total_records,
        COUNT(DISTINCT customer_id) AS unique_customers,
        COUNT(DISTINCT as_of_date) AS snapshot_dates,
        MIN(as_of_date) AS earliest_snapshot,
        MAX(as_of_date) AS latest_snapshot
    FROM churn_features_validation

    UNION ALL

    SELECT
        'Churn labels',
        COUNT(*),
        COUNT(DISTINCT customer_id),
        COUNT(DISTINCT as_of_date),
        MIN(as_of_date),
        MAX(as_of_date)
    FROM churn_labels_validation
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT 'Duplicate feature keys' AS check_name,
           COUNT(*) AS violations
    FROM (
        SELECT customer_id, as_of_date
        FROM churn_features_validation
        GROUP BY customer_id, as_of_date
        HAVING COUNT(*) > 1
    )

    UNION ALL

    SELECT 'Duplicate label keys', COUNT(*)
    FROM (
        SELECT customer_id, as_of_date
        FROM churn_labels_validation
        GROUP BY customer_id, as_of_date
        HAVING COUNT(*) > 1
    )

    UNION ALL

    SELECT 'Features without labels', COUNT(*)
    FROM churn_features_validation f
    LEFT ANTI JOIN churn_labels_validation l
      ON f.customer_id = l.customer_id
     AND f.as_of_date = l.as_of_date

    UNION ALL

    SELECT 'Labels without features', COUNT(*)
    FROM churn_labels_validation l
    LEFT ANTI JOIN churn_features_validation f
      ON f.customer_id = l.customer_id
     AND f.as_of_date = l.as_of_date
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        COUNT(*) AS total_records,

        COUNT_IF(
            customer_id IS NULL
            OR as_of_date IS NULL
            OR country IS NULL
            OR tenure_days IS NULL
            OR orders_180d IS NULL
            OR orders_90d IS NULL
            OR orders_30d IS NULL
            OR website_events_90d IS NULL
            OR carts_90d IS NULL
        ) AS null_required_features,

        COUNT_IF(
            tenure_days < 0
            OR orders_180d < 0
            OR orders_90d < 0
            OR orders_30d < 0
            OR days_since_last_order < 0
            OR website_events_90d < 0
            OR carts_90d < 0
        ) AS negative_features,

        COUNT_IF(
            orders_30d > orders_90d
            OR orders_90d > orders_180d
        ) AS invalid_order_windows,

        COUNT_IF(
            carts_90d > website_events_90d
        ) AS invalid_cart_counts,

        COUNT_IF(
            country NOT IN ('DE', 'NL')
        ) AS invalid_countries,

        COUNT_IF(
            days_since_last_order IS NULL
        ) AS null_recency_records

    FROM churn_features_validation
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        COUNT(*) AS total_labels,

        COUNT_IF(
            customer_id IS NULL
            OR as_of_date IS NULL
            OR label_window_end IS NULL
            OR churn_label IS NULL
        ) AS null_label_records,

        COUNT_IF(
            churn_label NOT IN (0, 1)
        ) AS invalid_labels,

        COUNT_IF(
            label_window_end <= as_of_date
        ) AS invalid_label_windows,

        MIN(DATEDIFF(label_window_end, as_of_date))
            AS minimum_window_days,

        MAX(DATEDIFF(label_window_end, as_of_date))
            AS maximum_window_days,

        MAX(label_window_end) AS latest_label_window_end

    FROM churn_labels_validation
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        COUNT(*) AS total_records,

        COUNT_IF(
            CAST(latest_order_feature_date AS DATE)
                > as_of_date
        ) AS future_order_features,

        COUNT_IF(
            CAST(latest_website_feature_timestamp AS DATE)
                > as_of_date
        ) AS future_website_features,

        COUNT_IF(
            CAST(latest_order_feature_date AS DATE)
                = as_of_date
        ) AS same_day_order_features,

        COUNT_IF(
            CAST(latest_website_feature_timestamp AS DATE)
                = as_of_date
        ) AS same_day_website_features

    FROM churn_features_validation
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        churn_label,
        COUNT(*) AS customer_snapshots,
        ROUND(
            100.0 * COUNT(*) /
            SUM(COUNT(*)) OVER (),
            2
        ) AS percentage
    FROM churn_labels_validation
    GROUP BY churn_label
    ORDER BY churn_label
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        f.country,
        COUNT(*) AS customer_snapshots,
        SUM(l.churn_label) AS churned_snapshots,
        ROUND(100.0 * AVG(l.churn_label), 2)
            AS churn_rate_pct

    FROM churn_features_validation f

    INNER JOIN churn_labels_validation l
      ON f.customer_id = l.customer_id
     AND f.as_of_date = l.as_of_date

    GROUP BY f.country
    ORDER BY f.country
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        as_of_date,
        COUNT(*) AS customer_snapshots,
        SUM(churn_label) AS churned_snapshots,
        ROUND(100.0 * AVG(churn_label), 2)
            AS churn_rate_pct

    FROM churn_labels_validation

    GROUP BY as_of_date
    ORDER BY as_of_date
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT
        l.churn_label,
        COUNT(*) AS customer_snapshots,

        ROUND(AVG(f.orders_30d), 2)
            AS avg_orders_30d,

        ROUND(AVG(f.orders_90d), 2)
            AS avg_orders_90d,

        ROUND(AVG(f.days_since_last_order), 2)
            AS avg_days_since_last_order,

        ROUND(AVG(f.website_events_90d), 2)
            AS avg_website_events,

        ROUND(AVG(f.carts_90d), 2)
            AS avg_carts

    FROM churn_features_validation f

    INNER JOIN churn_labels_validation l
      ON f.customer_id = l.customer_id
     AND f.as_of_date = l.as_of_date

    GROUP BY l.churn_label
    ORDER BY l.churn_label
"""))

# COMMAND ----------

