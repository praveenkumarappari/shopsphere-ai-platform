"""Generate directed upstream-to-downstream lineage from the shared catalog."""
from collections import defaultdict, deque
import pandas as pd
from data.synthetic_generator.generate_asset_metadata import RAW, build_catalog, write_dataset

def main():
    assets = pd.read_parquet(RAW / "data_assets/data_assets.parquet")
    planned, edges = build_catalog()
    ids = set(assets.asset_id)
    assert ids == set(planned.asset_id), "Regenerate metadata before dependencies."
    assert edges.upstream_asset_id.isin(ids).all()
    assert edges.downstream_asset_id.isin(ids).all()
    assert not edges.duplicated().any()
    assert (edges.upstream_asset_id != edges.downstream_asset_id).all()
    # Topological sort proves there are no lineage cycles.
    outgoing, degree = defaultdict(list), dict.fromkeys(ids, 0)
    for row in edges.itertuples(index=False):
        outgoing[row.upstream_asset_id].append(row.downstream_asset_id)
        degree[row.downstream_asset_id] += 1
    queue = deque(sorted(node for node in ids if degree[node] == 0))
    visited = 0
    while queue:
        node = queue.popleft()
        visited += 1
        for child in outgoing[node]:
            degree[child] -= 1
            if degree[child] == 0:
                queue.append(child)
    assert visited == len(ids), "Unexpected lineage cycle"
    # Verify the demonstration impact scenario.
    reachable = {"orders_ingestion"}
    stack = list(reachable)
    while stack:
        for child in outgoing[stack.pop()]:
            if child not in reachable:
                reachable.add(child)
                stack.append(child)
    assert {"daily_revenue_report", "customer_orders_report"} <= reachable
    edges.insert(0,"dependency_id",[f"DEP{i:05d}" for i in range(1,len(edges)+1)])
    write_dataset("asset_dependencies","asset_dependencies",edges)
    print("Orders ingestion downstream reports:",
          sorted(assets.loc[assets.asset_id.isin(reachable) & assets.asset_type.eq("Report"),"asset_id"]))

if __name__ == "__main__":
    main()
