from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import RANDOM_SEED

rng = np.random.default_rng(RANDOM_SEED + 600)

OUTPUT_DIR = Path("data/raw/inventory")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Load source datasets
products = pd.read_parquet("data/raw/products/products.parquet")
orders = pd.read_parquet("data/raw/orders/orders.parquet")
items = pd.read_parquet("data/raw/order_items/order_items.parquet")

orders["order_date"] = pd.to_datetime(orders["order_date"])
products["launch_date"] = pd.to_datetime(products["launch_date"])

# Only completed orders consume inventory in this simplified model
completed_orders = orders.loc[
    orders["order_status"] == "Completed",
    ["order_id", "order_date"]
]

sales = items.merge(
    completed_orders,
    on="order_id",
    how="inner"
)

# Aggregate sales to daily product demand
daily_sales = (
    sales.groupby(
        ["product_id", "order_date"],
        as_index=False
    )["quantity"].sum()
)

events = []
event_id = 1

for product in products.itertuples(index=False):

    stock = int(product.initial_stock)
    launch_date = pd.Timestamp(product.launch_date)

    product_sales = daily_sales[
        daily_sales["product_id"] == product.product_id
    ].set_index("order_date")["quantity"].to_dict()

    dates = pd.date_range(
        launch_date,
        "2026-12-31",
        freq="D"
    )

    for date in dates:

        demand = int(product_sales.get(date, 0))

        # Replenish when stock is insufficient
        if stock < demand + 50:
            replenishment = max(
                demand + 100 - stock,
                int(rng.integers(150, 501))
            )

            stock += replenishment

            events.append({
                "event_id": f"INV{event_id:09d}",
                "product_id": product.product_id,
                "event_date": date,
                "event_type": "REPLENISHMENT",
                "quantity_change": replenishment,
                "stock_after_event": stock,
            })

            event_id += 1

        if demand > 0:
            stock -= demand

            events.append({
                "event_id": f"INV{event_id:09d}",
                "product_id": product.product_id,
                "event_date": date,
                "event_type": "SALE",
                "quantity_change": -demand,
                "stock_after_event": stock,
            })

            event_id += 1

        # Occasional inventory adjustment
        if rng.random() < 0.01:
            adjustment = int(rng.integers(-5, 6))
            adjustment = max(adjustment, -stock)

            if adjustment != 0:
                stock += adjustment

                events.append({
                    "event_id": f"INV{event_id:09d}",
                    "product_id": product.product_id,
                    "event_date": date,
                    "event_type": "ADJUSTMENT",
                    "quantity_change": adjustment,
                    "stock_after_event": stock,
                })

                event_id += 1

df = pd.DataFrame(events)

# Validation
assert df["event_id"].is_unique
assert df["product_id"].isin(products["product_id"]).all()
assert (df["stock_after_event"] >= 0).all()

# Verify inventory balances
for product in products.itertuples(index=False):
    product_events = df[df["product_id"] == product.product_id]

    expected_final_stock = (
        int(product.initial_stock)
        + int(product_events["quantity_change"].sum())
    )

    if not product_events.empty:
        assert expected_final_stock == int(
            product_events.iloc[-1]["stock_after_event"]
        )

df.to_csv(OUTPUT_DIR / "inventory_events.csv", index=False)
df.to_parquet(OUTPUT_DIR / "inventory_events.parquet", index=False)

print("Inventory generation completed!")
print("Total events:", len(df))
print(df["event_type"].value_counts())