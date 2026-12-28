from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import (
    START_DATE,
    END_DATE,
    NUM_WEBSITE_EVENTS,
    RANDOM_SEED,
)

rng = np.random.default_rng(RANDOM_SEED + 700)

OUTPUT_DIR = Path("data/raw/website_events")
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

# Generate events within the historical period
dates = pd.date_range(START_DATE, END_DATE, freq="D")

# Product availability is checked using launch dates
products = products.sort_values("launch_date").reset_index(drop=True)

launch_dates = products["launch_date"].to_numpy(dtype="datetime64[ns]")
product_ids = products["product_id"].to_numpy()

# Customer registration dates
customers = customers.sort_values("registration_date").reset_index(drop=True)

registration_dates = customers[
    "registration_date"
].to_numpy(dtype="datetime64[ns]")

customer_ids = customers["customer_id"].to_numpy()

event_types = [
    "PRODUCT_VIEW",
    "SEARCH",
    "ADD_TO_CART",
    "CHECKOUT",
    "PURCHASE",
]

event_probabilities = [
    0.50,
    0.20,
    0.18,
    0.08,
    0.04,
]

devices = ["Mobile", "Desktop", "Tablet"]

events = []

# Generate events in chronological order
event_dates = np.sort(
    rng.choice(dates, size=NUM_WEBSITE_EVENTS)
)

for i, event_date in enumerate(event_dates, start=1):

    eligible_customers = np.searchsorted(
        registration_dates,
        event_date,
        side="right"
    )

    eligible_products = np.searchsorted(
        launch_dates,
        event_date,
        side="right"
    )

    if eligible_customers == 0 or eligible_products == 0:
        continue

    customer_index = int(rng.integers(eligible_customers))
    product_index = int(rng.integers(eligible_products))

    event_type = rng.choice(
        event_types,
        p=event_probabilities
    )

    event_timestamp = (
        pd.Timestamp(event_date)
        + pd.Timedelta(
            seconds=int(rng.integers(0, 86400))
        )
    )

    events.append({
        "event_id": f"WEB{i:09d}",
        "customer_id": customer_ids[customer_index],
        "product_id": product_ids[product_index],
        "event_type": event_type,
        "event_timestamp": event_timestamp,
        "device": rng.choice(devices, p=[0.65, 0.30, 0.05]),
    })

df = pd.DataFrame(events)

# Validation
assert df["event_id"].is_unique
assert df["customer_id"].isin(customers["customer_id"]).all()
assert df["product_id"].isin(products["product_id"]).all()

customer_dates = customers.set_index("customer_id")["registration_date"]
product_dates = products.set_index("product_id")["launch_date"]

assert (
    df["event_timestamp"].dt.normalize()
    >= df["customer_id"].map(customer_dates)
).all()

assert (
    df["event_timestamp"].dt.normalize()
    >= df["product_id"].map(product_dates)
).all()

df.to_csv(
    OUTPUT_DIR / "website_events.csv",
    index=False
)

df.to_parquet(
    OUTPUT_DIR / "website_events.parquet",
    index=False
)

print("Website events generation completed!")
print("Total events:", len(df))
print(df["event_type"].value_counts())