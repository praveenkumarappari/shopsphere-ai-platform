from pathlib import Path

import numpy as np
import pandas as pd

from data.synthetic_generator.config import RANDOM_SEED


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

rng = np.random.default_rng(RANDOM_SEED + 300)

NUM_ORDER_ITEMS = 350_000

OUTPUT_DIR = Path("data/raw/order_items")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. Load existing datasets
# --------------------------------------------------

orders = pd.read_parquet(
    "data/raw/orders/orders.parquet"
)

products = pd.read_parquet(
    "data/raw/products/products.parquet"
)

orders["order_date"] = pd.to_datetime(
    orders["order_date"]
)

products["launch_date"] = pd.to_datetime(
    products["launch_date"]
)

print(f"Loaded {len(orders):,} orders")
print(f"Loaded {len(products):,} products")


# --------------------------------------------------
# 3. Validate source datasets
# --------------------------------------------------

assert orders["order_id"].is_unique
assert products["product_id"].is_unique

assert not orders.empty
assert not products.empty

assert NUM_ORDER_ITEMS >= len(orders), (
    "Every order must contain at least one item."
)


# --------------------------------------------------
# 4. Determine number of items per order
# --------------------------------------------------

# Start with one item for every order.
items_per_order = np.ones(
    len(orders),
    dtype=np.int32
)

# Distribute remaining items across orders.
remaining_items = NUM_ORDER_ITEMS - len(orders)

extra_items = rng.multinomial(
    remaining_items,
    np.ones(len(orders)) / len(orders)
)

items_per_order += extra_items

assert items_per_order.sum() == NUM_ORDER_ITEMS

print(
    f"Total items to generate: "
    f"{items_per_order.sum():,}"
)


# --------------------------------------------------
# 5. Prepare product information
# --------------------------------------------------

products = products.sort_values(
    "launch_date"
).reset_index(drop=True)

product_launch_dates = products[
    "launch_date"
].to_numpy(dtype="datetime64[ns]")

product_ids = products["product_id"].to_numpy()

product_prices = products["base_price"].to_numpy()

product_costs = products["cost_price"].to_numpy()

product_categories = products["category"].to_numpy()

product_seasonality = products[
    "seasonality_factor"
].to_numpy()


# --------------------------------------------------
# 6. Generate order items
# --------------------------------------------------

order_items = []

item_counter = 1

for order, item_count in zip(
    orders.itertuples(index=False),
    items_per_order
):

    order_date = pd.Timestamp(order.order_date)

    # Find products available on the order date.
    eligible_count = np.searchsorted(
        product_launch_dates,
        np.datetime64(order_date),
        side="right"
    )

    if eligible_count == 0:
        raise ValueError(
            f"No products available for order "
            f"{order.order_id} on {order_date}"
        )

    eligible_indices = np.arange(eligible_count)

    # Determine seasonal product demand.
    category_weights = np.ones(
        eligible_count,
        dtype=float
    )

    month = order_date.month

    # Electronics demand increases in November/December.
    if month in [11, 12]:
        category_weights[
            product_categories[:eligible_count] == "Electronics"
        ] *= 1.5

    # Clothing demand increases in spring.
    if month in [3, 4, 5]:
        category_weights[
            product_categories[:eligible_count] == "Clothing"
        ] *= 1.3

    # Home demand increases in autumn.
    if month in [9, 10]:
        category_weights[
            product_categories[:eligible_count] == "Home"
        ] *= 1.2

    category_weights *= product_seasonality[:eligible_count]

    category_weights /= category_weights.sum()

    selected_indices = rng.choice(
        eligible_indices,
        size=item_count,
        replace=True,
        p=category_weights
    )

    for product_index in selected_indices:

        quantity = int(
            rng.choice(
                [1, 2, 3, 4, 5],
                p=[0.55, 0.25, 0.12, 0.06, 0.02]
            )
        )

        base_price = float(
            product_prices[product_index]
        )

        cost_price = float(
            product_costs[product_index]
        )

        # Promotional discount.
        discount_pct = float(
            rng.choice(
                [0.00, 0.05, 0.10, 0.15, 0.20],
                p=[0.55, 0.15, 0.15, 0.10, 0.05]
            )
        )

        # Stronger promotions during November.
        if month == 11:
            discount_pct = max(
                discount_pct,
                0.10
            )

        unit_price = round(
            base_price * (1 - discount_pct),
            2
        )

        line_total = round(
            quantity * unit_price,
            2
        )

        line_cost = round(
            quantity * cost_price,
            2
        )

        order_items.append({
            "order_item_id": f"OI{item_counter:09d}",
            "order_id": order.order_id,
            "product_id": product_ids[product_index],
            "quantity": quantity,
            "unit_price": unit_price,
            "discount_pct": discount_pct,
            "line_total": line_total,
            "line_cost": line_cost,
        })

        item_counter += 1


# --------------------------------------------------
# 7. Convert to DataFrame
# --------------------------------------------------

df = pd.DataFrame(order_items)

df["quantity"] = df["quantity"].astype("int16")

df["unit_price"] = df["unit_price"].astype("float64")

df["line_total"] = df["line_total"].astype("float64")

df["line_cost"] = df["line_cost"].astype("float64")


# --------------------------------------------------
# 8. Validate generated data
# --------------------------------------------------

assert len(df) == NUM_ORDER_ITEMS

assert df["order_item_id"].is_unique

assert df["order_id"].isin(
    orders["order_id"]
).all()

assert df["product_id"].isin(
    products["product_id"]
).all()

assert (df["quantity"] > 0).all()

assert (df["unit_price"] > 0).all()

assert (df["line_total"] > 0).all()

# Every order must have at least one item.
assert df["order_id"].nunique() == len(orders)

# Validate product launch dates.
validation = (
    df[["order_id", "product_id"]]
    .merge(
        orders[["order_id", "order_date"]],
        on="order_id"
    )
    .merge(
        products[["product_id", "launch_date"]],
        on="product_id"
    )
)

assert (
    validation["launch_date"]
    <= validation["order_date"]
).all()

# Validate revenue calculation.
expected_totals = (
    df["quantity"] * df["unit_price"]
).round(2)

assert np.allclose(
    df["line_total"],
    expected_totals
)


# --------------------------------------------------
# 9. Save CSV and Parquet
# --------------------------------------------------

csv_path = OUTPUT_DIR / "order_items.csv"

parquet_path = OUTPUT_DIR / "order_items.parquet"

df.to_csv(
    csv_path,
    index=False
)

df.to_parquet(
    parquet_path,
    index=False
)


# --------------------------------------------------
# 10. Display summary
# --------------------------------------------------

print("\nOrder item generation completed!")

print(f"Total order items: {len(df):,}")

print(
    f"Orders covered: "
    f"{df['order_id'].nunique():,}"
)

print(
    f"Products purchased: "
    f"{df['product_id'].nunique():,}"
)

print(
    f"Total generated line value: "
    f"EUR {df['line_total'].sum():,.2f}"
)

print("\nQuantity distribution:")
print(df["quantity"].value_counts())

print("\nSample records:")
print(df.head())

print("\nFiles saved:")
print(csv_path)
print(parquet_path)