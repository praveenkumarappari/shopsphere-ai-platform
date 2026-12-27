from pathlib import Path
import random

import numpy as np
import pandas as pd
from faker import Faker

from data.synthetic_generator.config import (
    START_DATE,
    END_DATE,
    NUM_CUSTOMERS,
    RANDOM_SEED,
)

# --------------------------------------------------
# 1. Reproducibility
# --------------------------------------------------

random.seed(RANDOM_SEED)
rng = np.random.default_rng(RANDOM_SEED)

fake_de = Faker("de_DE")
fake_nl = Faker("nl_NL")

fake_de.seed_instance(RANDOM_SEED)
fake_nl.seed_instance(RANDOM_SEED + 1)

# --------------------------------------------------
# 2. Configuration
# --------------------------------------------------

OUTPUT_DIR = Path("data/raw/customers")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

countries = ["DE", "NL"]
country_probabilities = [0.65, 0.35]

acquisition_channels = [
    "Organic Search",
    "Paid Search",
    "Social Media",
    "Referral",
    "Email Campaign",
]

channel_probabilities = [
    0.35,
    0.25,
    0.20,
    0.15,
    0.05,
]

segments = ["Budget", "Regular", "Premium"]
segment_probabilities = [0.40, 0.45, 0.15]

# --------------------------------------------------
# 3. Generate registration dates
# --------------------------------------------------

date_range = pd.date_range(
    start=START_DATE,
    end=END_DATE,
    freq="D",
)

# --------------------------------------------------
# 4. Generate customers
# --------------------------------------------------

customers = []

for i in range(1, NUM_CUSTOMERS + 1):

    country = rng.choice(
        countries,
        p=country_probabilities,
    )

    fake = fake_de if country == "DE" else fake_nl

    registration_date = rng.choice(date_range)

    acquisition_channel = rng.choice(
        acquisition_channels,
        p=channel_probabilities,
    )

    customer_segment = rng.choice(
        segments,
        p=segment_probabilities,
    )

    # Synthetic behavioral characteristics
    purchase_frequency = {
        "Budget": 0.6,
        "Regular": 1.5,
        "Premium": 3.0,
    }[customer_segment]

    churn_risk_factor = {
        "Budget": 0.65,
        "Regular": 0.35,
        "Premium": 0.15,
    }[customer_segment]

    customer = {
        "customer_id": f"C{i:06d}",
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "country": country,
        "city": fake.city(),
        "registration_date": registration_date,
        "acquisition_channel": acquisition_channel,
        "customer_segment": customer_segment,
        "purchase_frequency_factor": purchase_frequency,
        "churn_risk_factor": churn_risk_factor,
    }

    customers.append(customer)

# --------------------------------------------------
# 5. Convert to DataFrame
# --------------------------------------------------

df = pd.DataFrame(customers)

df["registration_date"] = pd.to_datetime(
    df["registration_date"]
)

# --------------------------------------------------
# 6. Validate generated data
# --------------------------------------------------

assert df["customer_id"].is_unique
assert len(df) == NUM_CUSTOMERS
assert df["registration_date"].between(
    pd.Timestamp(START_DATE),
    pd.Timestamp(END_DATE),
).all()

# --------------------------------------------------
# 7. Save CSV and Parquet
# --------------------------------------------------

csv_path = OUTPUT_DIR / "customers.csv"
parquet_path = OUTPUT_DIR / "customers.parquet"

df.to_csv(csv_path, index=False)
df.to_parquet(parquet_path, index=False)

# --------------------------------------------------
# 8. Display summary
# --------------------------------------------------

print("\nCustomer generation completed!")

print(f"Total customers: {len(df):,}")

print("\nCustomers by country:")
print(df["country"].value_counts())

print("\nCustomers by segment:")
print(df["customer_segment"].value_counts())

print("\nRegistration date range:")
print(df["registration_date"].min())
print(df["registration_date"].max())

print("\nSample records:")
print(df.head())

print("\nFiles saved:")
print(csv_path)
print(parquet_path)