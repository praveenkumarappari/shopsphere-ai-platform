"""Create searchable synthetic documentation grounded in the catalog and run error codes."""
import pandas as pd
from data.synthetic_generator.generate_asset_metadata import RAW, write_dataset, DOMAINS

def main():
    assets = pd.read_parquet(RAW / "data_assets/data_assets.parquet")
    edges = pd.read_parquet(RAW / "asset_dependencies/asset_dependencies.parquet")
    runs = pd.read_parquet(RAW / "pipeline_runs/pipeline_runs.parquet")
    documents = []
    def add(asset_id,title,doc_type,content):
        documents.append(dict(document_id=f"DOC{len(documents)+1:05d}",
            asset_id=asset_id,title=title,document_type=doc_type,content=content,
            source_uri=f"synthetic://shopsphere/docs/{len(documents)+1:05d}",
            document_status="PLANNED_SYNTHETIC"))

    for asset in assets.itertuples(index=False):
        if asset.asset_type == "DataQualityCheck":
            continue
        upstream = sorted(edges.loc[edges.downstream_asset_id.eq(asset.asset_id),"upstream_asset_id"])
        downstream = sorted(edges.loc[edges.upstream_asset_id.eq(asset.asset_id),"downstream_asset_id"])
        content = (f"ShopSphere planned {asset.asset_type}: {asset.asset_name}. "
                   f"Owner: {asset.owner}. Layer: {asset.layer}. {asset.description}. "
                   f"Direct upstream: {', '.join(upstream) or 'none in catalog'}. "
                   f"Direct downstream: {', '.join(downstream) or 'none in catalog'}. ")
        if asset.asset_type == "Pipeline":
            # Keep guidance generic enough to fit both ingestion and transformation.
            domain = asset.asset_id.removesuffix("_ingestion").removesuffix("_silver_transform")
            key = DOMAINS[domain][1]
            content += (f"Runbook: For SCHEMA_MISMATCH compare the source schema with the "
                        f"expected schema and validate required fields including {key}. "
                        "For DATA_QUALITY inspect quarantined records, nulls and referential rules. "
                        "For SOURCE_UNAVAILABLE verify source path, availability and authorized access. "
                        "For TIMEOUT inspect execution metrics and data volume. Fix the root cause, "
                        "rerun idempotently and validate downstream outputs before reporting recovery.")
            kind = "Runbook"
        elif asset.asset_type == "MLModel" or "features" in asset.asset_id:
            content += "Use chronological training and validation splits. Include only information available at the prediction cutoff. Never use future shipment, refund or ticket outcomes."
            kind = "ML Design"
        elif asset.asset_type == "BusinessMetric":
            content += "Metric is a planned definition; validate it against curated data and approved SQL before serving values."
            kind = "Metric Definition"
        elif asset.asset_id in ("stg_orders","fct_orders","gold.fct_orders","fct_daily_sales","gold.fct_daily_sales"):
            content += "Do not interpret gross order-item value as recognized revenue. Reconcile payment outcomes, completed orders and refunds."
            kind = "Model Documentation"
        else:
            kind = "Asset Documentation"
        add(asset.asset_id,f"{asset.asset_name} — {kind}",kind,content)

    add("orders_ingestion","Orders Schema Change Guide","Troubleshooting Guide",
        "SCHEMA_MISMATCH: compare incoming order headers with the agreed schema. "
        "Check order_id, customer_id, order_date and order_status. Quarantine incompatible inputs; "
        "do not remove required fields or silently coerce invalid dates. After correcting the source "
        "contract, validate Bronze ingestion, Silver transformations, dbt tests and impacted reports.")
    # Link an explicit synthetic evidence record, distinct from a generic runbook.
    demo = runs.loc[runs.is_demo_incident & runs.status.eq("Failed")].iloc[0]
    add(demo.pipeline_id,"Synthetic Orders Schema Mismatch Incident","Incident Record",
        f"Simulated run {demo.run_id}, incident {demo.incident_id}, at {demo.start_time}: "
        f"{demo.error_message} This planned scenario has no recorded retry. "
        "Consult the Orders Schema Change Guide and verify lineage before recommending a rerun.")

    df = pd.DataFrame(documents)
    assert df.document_id.is_unique
    assert df.asset_id.isin(assets.asset_id).all()
    assert df.content.str.len().gt(30).all()
    assert df.content.str.contains("SCHEMA_MISMATCH",regex=False).any()
    write_dataset("technical_documents","technical_documents",df)
    print(df.document_type.value_counts().to_string())

if __name__ == "__main__":
    main()
