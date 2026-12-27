from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import (
    START_DATE,
    END_DATE,
    NUM_ORDERS,
    RANDOM_SEED,
)

# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

rng = np.random.default_rng(RANDOM_SEED + 200)

OUTPUT_DIR = Path("data/raw/orders")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

customers = pd.read_parquet(
    "data/raw/customers/customers.parquet"
)

products = pd.read_parquet(
    "data/raw/products/products.parquet"
)

customers["registration_date"] = pd.to_datetime(
    customers["registration_date"]
)

products["launch_date"] = pd.to_datetime(
    products["launch_date"]
)

# --------------------------------------------------
# 2. Generate order dates
# --------------------------------------------------

dates = pd.date_range(
    START_DATE,
    END_DATE,
    freq="D",
)

weights = []

for date in dates:

    weight = 1.0

    # Weekend effect
    if date.weekday() >= 5:
        weight *= 1.2

    # November promotional period
    if date.month == 11:
        weight *= 1.5

    # December holiday season
    if date.month == 12:
        weight *= 1.7

    # Summer slowdown
    if date.month in [7, 8]:
        weight *= 0.85

    weights.append(weight)

weights = np.array(weights, dtype=float)
weights = weights / weights.sum()

order_dates = rng.choice(
    dates,
    size=NUM_ORDERS,
    p=weights,
)

order_dates = pd.to_datetime(order_dates)

# --------------------------------------------------
# 3. Generate orders
# --------------------------------------------------

orders = []

customer_ids = customers["customer_id"].to_numpy()

registration_dates = customers[
    "registration_date"
].to_numpy()

purchase_factors = customers[
    "purchase_frequency_factor"
].to_numpy()

for i, order_date in enumerate(order_dates, start=1):

    # Find customers registered before order date
    eligible_mask = (
        registration_dates <= np.datetime64(order_date)
    )

    eligible_ids = customer_ids[eligible_mask]

    eligible_weights = purchase_factors[eligible_mask]

    eligible_weights = (
        eligible_weights / eligible_weights.sum()
    )

    customer_id = rng.choice(
        eligible_ids,
        p=eligible_weights,
    )

    status = rng.choice(
        ["Completed", "Cancelled", "Pending"],
        p=[0.88, 0.07, 0.05],
    )

    orders.append({
        "order_id": f"O{i:08d}",
        "customer_id": customer_id,
        "order_date": order_date,
        "order_status": status,
        "currency": "EUR",
    })

# --------------------------------------------------
# 4. Convert to DataFrame
# --------------------------------------------------

df = pd.DataFrame(orders)

df["order_date"] = pd.to_datetime(df["order_date"])

df = df.sort_values(
    "order_date"
).reset_index(drop=True)

# --------------------------------------------------
# 5. Data validation
# --------------------------------------------------

assert len(df) == NUM_ORDERS

assert df["order_id"].is_unique

assert df["customer_id"].isin(
    customers["customer_id"]
).all()

assert df["order_date"].between(
    pd.Timestamp(START_DATE),
    pd.Timestamp(END_DATE),
).all()

# Validate customer registration dates
validation = df.merge(
    customers[["customer_id", "registration_date"]],
    on="customer_id",
    how="left",
)

assert (
    validation["order_date"]
    >= validation["registration_date"]
).all()

# --------------------------------------------------
# 6. Save outputs
# --------------------------------------------------

csv_path = OUTPUT_DIR / "orders.csv"
parquet_path = OUTPUT_DIR / "orders.parquet"

df.to_csv(csv_path, index=False)
df.to_parquet(parquet_path, index=False)

# --------------------------------------------------
# 7. Summary
# --------------------------------------------------

print("\nOrder generation completed!")

print(f"Total orders: {len(df):,}")

print("\nOrders by status:")
print(df["order_status"].value_counts())

print("\nOrders by year:")
print(df["order_date"].dt.year.value_counts())

print("\nMonthly order counts:")
print(
    df.groupby(
        df["order_date"].dt.to_period("M")
    ).size()
)

print("\nFiles saved:")
print(csv_path)
print(parquet_path)