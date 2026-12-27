from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

from data.synthetic_generator.config import (
    START_DATE,
    END_DATE,
    NUM_PRODUCTS,
    RANDOM_SEED,
)

# ----------------------------------------
# 1. Initialize reproducible generators
# ----------------------------------------

rng = np.random.default_rng(RANDOM_SEED + 100)
fake = Faker()
fake.seed_instance(RANDOM_SEED + 100)

OUTPUT_DIR = Path("data/raw/products")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# ----------------------------------------
# 2. Define product catalog
# ----------------------------------------

catalog = {
    "Electronics": {
        "Smartphones": (200, 1200),
        "Laptops": (500, 2500),
        "Headphones": (30, 400),
        "Smartwatches": (80, 600),
    },
    "Clothing": {
        "T-Shirts": (10, 60),
        "Jeans": (30, 150),
        "Jackets": (50, 300),
        "Shoes": (40, 250),
    },
    "Home": {
        "Furniture": (100, 1500),
        "Kitchen": (20, 500),
        "Lighting": (15, 250),
        "Decor": (10, 200),
    },
}

brands = [
    "NovaTech",
    "UrbanWear",
    "HomeNest",
    "EcoLiving",
    "PrimeGear",
    "NordStyle",
]

# ----------------------------------------
# 3. Generate products
# ----------------------------------------

products = []

date_range = pd.date_range(
    start=START_DATE,
    end=END_DATE,
    freq="D",
)

categories = list(catalog.keys())

for i in range(1, NUM_PRODUCTS + 1):

    category = rng.choice(categories)

    subcategory = rng.choice(
        list(catalog[category].keys())
    )

    min_price, max_price = catalog[category][subcategory]

    base_price = round(
        float(rng.uniform(min_price, max_price)),
        2,
    )

    cost_ratio = float(rng.uniform(0.45, 0.75))

    cost_price = round(base_price * cost_ratio, 2)

    brand = rng.choice(brands)

    # Ensure an initial product catalog exists
    if i <= 200:
        launch_date = pd.Timestamp(START_DATE)
    else:
        launch_date = rng.choice(date_range)

    initial_stock = int(rng.integers(50, 1000))

    seasonality_factor = {
        "Electronics": 1.3,
        "Clothing": 1.2,
        "Home": 1.1,
    }[category]

    products.append({
        "product_id": f"P{i:05d}",
        "product_name": f"{brand} {subcategory} {i}",
        "category": category,
        "subcategory": subcategory,
        "brand": brand,
        "base_price": base_price,
        "cost_price": cost_price,
        "launch_date": launch_date,
        "initial_stock": initial_stock,
        "seasonality_factor": seasonality_factor,
    })

# ----------------------------------------
# 4. Convert to DataFrame
# ----------------------------------------

df = pd.DataFrame(products)

df["launch_date"] = pd.to_datetime(df["launch_date"])

# ----------------------------------------
# 5. Data validation
# ----------------------------------------

assert len(df) == NUM_PRODUCTS
assert df["product_id"].is_unique
assert (df["base_price"] > 0).all()
assert (df["cost_price"] < df["base_price"]).all()

assert df["launch_date"].between(
    pd.Timestamp(START_DATE),
    pd.Timestamp(END_DATE),
).all()

# ----------------------------------------
# 6. Save datasets
# ----------------------------------------

csv_path = OUTPUT_DIR / "products.csv"
parquet_path = OUTPUT_DIR / "products.parquet"

df.to_csv(csv_path, index=False)
df.to_parquet(parquet_path, index=False)

# ----------------------------------------
# 7. Summary
# ----------------------------------------

print("\nProduct generation completed!")
print(f"Total products: {len(df):,}")

print("\nProducts by category:")
print(df["category"].value_counts())

print("\nPrice statistics:")
print(df["base_price"].describe())

print("\nSample products:")
print(df.head())

print("\nFiles saved:")
print(csv_path)
print(parquet_path)