from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import RANDOM_SEED

# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

rng = np.random.default_rng(RANDOM_SEED + 400)

OUTPUT_DIR = Path("data/raw/payments")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------
# 2. Load source datasets
# --------------------------------------------------

orders = pd.read_parquet(
    "data/raw/orders/orders.parquet"
)

order_items = pd.read_parquet(
    "data/raw/order_items/order_items.parquet"
)

orders["order_date"] = pd.to_datetime(
    orders["order_date"]
)

# --------------------------------------------------
# 3. Calculate actual order totals
# --------------------------------------------------

order_totals = (
    order_items
    .groupby("order_id", as_index=False)
    .agg(order_amount=("line_total", "sum"))
)

order_totals["order_amount"] = (
    order_totals["order_amount"].round(2)
)

payments_source = orders.merge(
    order_totals,
    on="order_id",
    how="left",
    validate="one_to_one"
)

assert payments_source["order_amount"].notna().all()

# --------------------------------------------------
# 4. Generate payment records
# --------------------------------------------------

payment_methods = [
    "Credit Card",
    "Debit Card",
    "PayPal",
    "Bank Transfer",
    "iDEAL",
]

method_probabilities = [
    0.35,
    0.20,
    0.25,
    0.10,
    0.10,
]

payments = []

for i, order in enumerate(
    payments_source.itertuples(index=False),
    start=1
):

    payment_method = rng.choice(
        payment_methods,
        p=method_probabilities
    )

    payment_status = "Pending"
    refund_amount = 0.0

    if order.order_status == "Completed":
        payment_status = "Success"

    elif order.order_status == "Cancelled":

        payment_status = rng.choice(
            ["Failed", "Refunded"],
            p=[0.60, 0.40]
        )

        if payment_status == "Refunded":
            refund_amount = float(order.order_amount)

    payment_delay_minutes = int(
        rng.integers(1, 180)
    )

    payment_timestamp = (
        pd.Timestamp(order.order_date)
        + pd.Timedelta(
            minutes=payment_delay_minutes
        )
    )

    payments.append({
        "payment_id": f"PAY{i:08d}",
        "order_id": order.order_id,
        "payment_method": payment_method,
        "payment_status": payment_status,
        "payment_timestamp": payment_timestamp,
        "order_amount": round(
            float(order.order_amount), 2
        ),
        "refund_amount": round(
            refund_amount, 2
        ),
        "currency": "EUR",
    })

# --------------------------------------------------
# 5. Convert to DataFrame
# --------------------------------------------------

df = pd.DataFrame(payments)

# --------------------------------------------------
# 6. Validate payment records
# --------------------------------------------------

assert len(df) == len(orders)

assert df["payment_id"].is_unique

assert df["order_id"].is_unique

assert df["order_id"].isin(
    orders["order_id"]
).all()

assert (df["order_amount"] > 0).all()

assert (df["refund_amount"] >= 0).all()

assert (
    df["refund_amount"]
    <= df["order_amount"]
).all()

assert (
    df.loc[
        df["payment_status"] == "Refunded",
        "refund_amount"
    ]
    ==
    df.loc[
        df["payment_status"] == "Refunded",
        "order_amount"
    ]
).all()

# --------------------------------------------------
# 7. Save CSV and Parquet
# --------------------------------------------------

csv_path = OUTPUT_DIR / "payments.csv"
parquet_path = OUTPUT_DIR / "payments.parquet"

df.to_csv(csv_path, index=False)
df.to_parquet(parquet_path, index=False)

# --------------------------------------------------
# 8. Display summary
# --------------------------------------------------

print("\nPayment generation completed!")

print(f"Total payments: {len(df):,}")

print("\nPayment statuses:")
print(df["payment_status"].value_counts())

print("\nPayment methods:")
print(df["payment_method"].value_counts())

print("\nTotal order value:")
print(f"EUR {df['order_amount'].sum():,.2f}")

print("\nTotal refunds:")
print(f"EUR {df['refund_amount'].sum():,.2f}")

print("\nFiles saved:")
print(csv_path)
print(parquet_path)