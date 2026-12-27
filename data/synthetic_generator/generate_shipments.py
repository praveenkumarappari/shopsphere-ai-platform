from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import RANDOM_SEED

rng = np.random.default_rng(RANDOM_SEED + 500)

OUTPUT_DIR = Path("data/raw/shipments")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------
# 1. Load orders and customers
# --------------------------------------------------

orders = pd.read_parquet(
    "data/raw/orders/orders.parquet"
)

customers = pd.read_parquet(
    "data/raw/customers/customers.parquet"
)

orders["order_date"] = pd.to_datetime(
    orders["order_date"]
)

# --------------------------------------------------
# 2. Join customer country
# --------------------------------------------------

source = orders.merge(
    customers[["customer_id", "country"]],
    on="customer_id",
    how="left",
    validate="many_to_one"
)

assert source["country"].notna().all()

# --------------------------------------------------
# 3. Generate shipments
# --------------------------------------------------

shipments = []

shipment_counter = 1

for order in source.itertuples(index=False):

    # Cancelled orders are not shipped.
    if order.order_status == "Cancelled":
        continue

    # Some pending orders have not shipped.
    if order.order_status == "Pending":
        if rng.random() < 0.80:
            continue

    carrier = rng.choice(
        ["DHL", "DPD", "PostNL", "UPS"],
        p=[0.40, 0.25, 0.25, 0.10]
    )

    processing_days = int(
        rng.integers(1, 4)
    )

    shipping_date = (
        pd.Timestamp(order.order_date)
        + pd.Timedelta(days=processing_days)
    )

    # Cross-border delivery may take longer.
    if order.country == "NL":
        delivery_days = int(
            rng.integers(2, 7)
        )
    else:
        delivery_days = int(
            rng.integers(1, 5)
        )

    expected_delivery_date = (
        shipping_date
        + pd.Timedelta(days=delivery_days)
    )

    # Simulate delivery delays.
    delayed = rng.random() < 0.15

    additional_delay = (
        int(rng.integers(1, 6))
        if delayed
        else 0
    )

    actual_delivery_date = (
        expected_delivery_date
        + pd.Timedelta(days=additional_delay)
    )

    delivery_status = (
        "Delayed" if delayed else "Delivered"
    )

    shipments.append({
        "shipment_id": f"SHP{shipment_counter:08d}",
        "order_id": order.order_id,
        "carrier": carrier,
        "shipping_date": shipping_date,
        "expected_delivery_date": expected_delivery_date,
        "actual_delivery_date": actual_delivery_date,
        "delivery_status": delivery_status,
        "delay_days": additional_delay,
        "destination_country": order.country,
    })

    shipment_counter += 1

# --------------------------------------------------
# 4. Create DataFrame
# --------------------------------------------------

df = pd.DataFrame(shipments)

# --------------------------------------------------
# 5. Validate
# --------------------------------------------------

assert df["shipment_id"].is_unique

assert df["order_id"].is_unique

assert df["order_id"].isin(
    orders["order_id"]
).all()

assert (df["delay_days"] >= 0).all()

assert (
    df["actual_delivery_date"]
    >= df["shipping_date"]
).all()

# --------------------------------------------------
# 6. Save
# --------------------------------------------------

csv_path = OUTPUT_DIR / "shipments.csv"
parquet_path = OUTPUT_DIR / "shipments.parquet"

df.to_csv(csv_path, index=False)
df.to_parquet(parquet_path, index=False)

# --------------------------------------------------
# 7. Summary
# --------------------------------------------------

print("\nShipment generation completed!")

print(f"Total shipments: {len(df):,}")

print("\nDelivery statuses:")
print(df["delivery_status"].value_counts())

print("\nAverage delivery delay:")
print(round(df["delay_days"].mean(), 2))

print("\nFiles saved:")
print(csv_path)
print(parquet_path)