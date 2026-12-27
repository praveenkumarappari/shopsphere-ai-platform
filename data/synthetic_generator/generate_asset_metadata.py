"""Generate the shared, planned ShopSphere asset catalog."""
from pathlib import Path
import pandas as pd

RAW = Path("data/raw")
DOMAINS = {
    "customers": ("Customer profiles and registration history", "customer_id"),
    "products": ("Product catalog, launch dates and initial stock", "product_id"),
    "orders": ("Order headers, customers, dates and lifecycle status", "order_id"),
    "order_items": ("Product quantities, prices, discounts and order line totals", "order_id"),
    "payments": ("Payment attempts, outcomes and refund information", "order_id"),
    "shipments": ("Carrier, expected and actual delivery dates and delay days", "shipment_id"),
    "inventory_events": ("Product stock movements and balances", "event_id"),
    "website_events": ("Customer website actions, devices and event timestamps", "event_id"),
    "support_tickets": ("Customer issues, resolution and satisfaction", "ticket_id"),
}
# Model inputs are upstream asset IDs, not SQL statements.
MARTS = {
    "fct_orders": ["stg_orders", "stg_order_items", "stg_customers", "stg_payments"],
    "dim_customers": ["stg_customers"],
    "dim_products": ["stg_products"],
    "fct_daily_sales": ["fct_orders"],
    "fct_product_sales": ["fct_orders", "stg_order_items", "dim_products"],
    "fct_payments": ["stg_payments", "stg_orders"],
    "fct_shipments": ["stg_shipments", "stg_orders"],
    "fct_inventory": ["stg_inventory_events", "dim_products"],
    "fct_website_activity": ["stg_website_events", "dim_customers"],
    "fct_support": ["stg_support_tickets", "dim_customers", "stg_orders"],
    "customer_lifetime_value": ["fct_orders", "dim_customers"],
    "customer_engagement": ["fct_website_activity", "fct_orders", "fct_support"],
    "customer_churn_features": ["fct_orders", "fct_shipments", "customer_engagement", "fct_payments"],
    "daily_forecast_features": ["fct_daily_sales", "fct_product_sales", "fct_inventory"],
    "payment_success_rate": ["fct_payments"],
}
# report, metric, upstream gold model, metric definition
REPORTS = [
    ("daily_revenue_report", "net_revenue", "fct_daily_sales", "Completed sales with successful payments net of applicable refunds"),
    ("customer_orders_report", "completed_orders", "fct_orders", "Count of completed orders"),
    ("product_performance_report", "units_sold", "fct_product_sales", "Quantity sold on completed orders"),
    ("payment_performance_report", "payment_success_rate_metric", "payment_success_rate", "Successful payments divided by payment attempts"),
    ("delivery_performance_report", "late_delivery_rate", "fct_shipments", "Late delivered shipments divided by delivered shipments"),
    ("inventory_report", "closing_stock", "fct_inventory", "Latest stock balance by product"),
    ("website_activity_report", "website_events_count", "fct_website_activity", "Count of observed website events, not confirmed purchases"),
    ("customer_support_report", "average_resolution_days", "fct_support", "Mean resolution time for resolved tickets"),
    ("customer_value_report", "customer_lifetime_value_metric", "customer_lifetime_value", "Historical net sales per customer"),
    ("customer_engagement_report", "engaged_customers", "customer_engagement", "Customers with qualifying observed activity"),
]

def write_dataset(folder, name, df):
    path = RAW / folder
    path.mkdir(parents=True, exist_ok=True)
    df.to_csv(path / f"{name}.csv", index=False)
    df.to_parquet(path / f"{name}.parquet", index=False)
    print(f"{name}: {len(df):,} rows")

def build_catalog():
    assets, edges = [], []
    def add(asset_id, asset_type, name, layer, owner, description):
        assets.append(dict(asset_id=asset_id, asset_type=asset_type,
                           asset_name=name, layer=layer, owner=owner,
                           description=description, implementation_status="PLANNED"))
    def edge(a, b, relationship):
        edges.append(dict(upstream_asset_id=a, downstream_asset_id=b,
                          relationship_type=relationship))
    for domain, (description, key) in DOMAINS.items():
        raw, bronze, silver = f"raw.{domain}", f"bronze.{domain}", f"silver.{domain}"
        ingestion, transform, stg = f"{domain}_ingestion", f"{domain}_silver_transform", f"stg_{domain}"
        add(raw, "Dataset", raw, "Raw", "Data Engineering", description)
        add(ingestion, "Pipeline", ingestion, "Bronze", "Data Engineering",
            f"Ingest raw {domain} into {bronze}; validate expected source schema")
        add(bronze, "Dataset", bronze, "Bronze", "Data Engineering",
            f"Raw-preserving Delta table for {domain}")
        add(transform, "Pipeline", transform, "Silver", "Data Engineering",
            f"Clean {bronze}, validate types, keys and domain-specific rules")
        add(silver, "Dataset", silver, "Silver", "Data Engineering",
            f"Validated and standardized {domain} records")
        add(stg, "DbtModel", stg, "Staging", "Analytics Engineering",
            f"Standardize curated {silver} data for dbt marts")
        for a,b,r in [(raw,ingestion,"READ_BY"),(ingestion,bronze,"WRITES_TO"),
                      (bronze,transform,"READ_BY"),(transform,silver,"WRITES_TO"),
                      (silver,stg,"FEEDS")]:
            edge(a,b,r)
        for check in ("not_null", "domain_rules"):
            test = f"test_{domain}_{check}"
            desc = f"Validate required {key} values" if check == "not_null" else f"Validate business rules for {domain}"
            add(test, "DataQualityCheck", test, "Staging", "Analytics Engineering", desc)
            edge(stg,test,"CHECKED_BY")

    for model, inputs in MARTS.items():
        gold = f"gold.{model}"
        add(model,"DbtModel",model,"Gold","Analytics Engineering",
            f"Business model derived from {', '.join(inputs)}")
        add(gold,"Dataset",gold,"Gold","Analytics Engineering",
            f"Published output of {model}")
        for upstream in inputs:
            # dbt model dependencies refer to model IDs, not physical aliases.
            edge(upstream,model,"FEEDS")
        edge(model,gold,"WRITES_TO")

    for report, metric, model, description in REPORTS:
        add(metric,"BusinessMetric",metric,"Serving","Business Intelligence",description)
        add(report,"Report",report,"Serving","Business Intelligence",f"Report presenting {metric}")
        edge(f"gold.{model}",metric,"FEEDS")
        edge(metric,report,"POWERS")

    # ML assets are planned: features and labels must obey an as-of cutoff.
    for model, features, output, report in [
        ("churn_model", "customer_churn_features", "churn_predictions", "churn_risk_report"),
        ("sales_forecast_model", "daily_forecast_features", "sales_forecasts", "sales_forecast_report"),
    ]:
        add(model,"MLModel",model,"ML","Data Science",f"Train {model} with time-based splits and leakage checks")
        add(output,"Dataset",output,"ML","Data Science",f"Predictions produced by {model}")
        add(report,"Report",report,"Serving","Business Intelligence",f"Monitor {output}")
        edge(f"gold.{features}",model,"FEEDS")
        edge(model,output,"WRITES_TO")
        edge(output,report,"POWERS")

    # Some Silver transformations need related validated data.
    for upstream, downstream in [
        ("customers","orders"),("orders","order_items"),("products","order_items"),
        ("orders","payments"),("orders","shipments"),("products","inventory_events"),
        ("order_items","inventory_events"),("customers","website_events"),
        ("products","website_events"),("orders","support_tickets"),
        ("shipments","support_tickets"),("payments","support_tickets"),
    ]:
        edge(f"silver.{upstream}",f"{downstream}_silver_transform","READ_BY")
    return pd.DataFrame(assets), pd.DataFrame(edges)

def main():
    assets, _ = build_catalog()
    assert assets.asset_id.is_unique
    assert assets.notna().all().all()
    write_dataset("data_assets","data_assets",assets)
    print(assets.asset_type.value_counts().to_string())

if __name__ == "__main__":
    main()
