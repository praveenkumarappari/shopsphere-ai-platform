from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import (
    NUM_SUPPORT_TICKETS,
    RANDOM_SEED,
)

rng = np.random.default_rng(RANDOM_SEED + 800)

OUTPUT_DIR = Path("data/raw/support_tickets")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

orders = pd.read_parquet(
    "data/raw/orders/orders.parquet"
)

orders["order_date"] = pd.to_datetime(
    orders["order_date"]
)

shipments = pd.read_parquet(
    "data/raw/shipments/shipments.parquet"
)

payments = pd.read_parquet(
    "data/raw/payments/payments.parquet"
)

source = (
    orders
    .merge(
        shipments[
            ["order_id", "delivery_status", "delay_days"]
        ],
        on="order_id",
        how="left"
    )
    .merge(
        payments[
            ["order_id", "payment_status"]
        ],
        on="order_id",
        how="left"
    )
)

# Prefer orders with operational problems
weights = np.ones(len(source), dtype=float)

weights += np.where(
    source["delivery_status"] == "Delayed",
    3.0,
    0.0
)

weights += np.where(
    source["payment_status"].isin(["Failed", "Refunded"]),
    2.0,
    0.0
)

weights /= weights.sum()

selected_indices = rng.choice(
    len(source),
    size=NUM_SUPPORT_TICKETS,
    replace=True,
    p=weights
)

tickets = []

for i, index in enumerate(selected_indices, start=1):

    order = source.iloc[index]

    if order["delivery_status"] == "Delayed":
        issue_type = "Delivery Delay"

    elif order["payment_status"] == "Failed":
        issue_type = "Payment Issue"

    elif order["payment_status"] == "Refunded":
        issue_type = "Refund Request"

    else:
        issue_type = rng.choice(
            ["Product Quality", "General Inquiry"],
            p=[0.40, 0.60]
        )

    priority = rng.choice(
        ["Low", "Medium", "High"],
        p=[0.30, 0.50, 0.20]
    )

    created_at = (
        pd.Timestamp(order["order_date"])
        + pd.Timedelta(
            days=int(rng.integers(1, 15))
        )
    )

    resolution_days = int(rng.integers(1, 11))

    resolved_at = (
        created_at
        + pd.Timedelta(days=resolution_days)
    )

    tickets.append({
        "ticket_id": f"TKT{i:08d}",
        "customer_id": order["customer_id"],
        "order_id": order["order_id"],
        "issue_type": issue_type,
        "priority": priority,
        "created_at": created_at,
        "resolved_at": resolved_at,
        "resolution_days": resolution_days,
        "status": "Resolved",
        "satisfaction_score": int(rng.integers(1, 6)),
    })

df = pd.DataFrame(tickets)

# Validation
assert len(df) == NUM_SUPPORT_TICKETS
assert df["ticket_id"].is_unique
assert df["order_id"].isin(orders["order_id"]).all()
assert (df["resolved_at"] >= df["created_at"]).all()

df.to_csv(
    OUTPUT_DIR / "support_tickets.csv",
    index=False
)

df.to_parquet(
    OUTPUT_DIR / "support_tickets.parquet",
    index=False
)

print("Support ticket generation completed!")
print("Total tickets:", len(df))
print(df["issue_type"].value_counts())