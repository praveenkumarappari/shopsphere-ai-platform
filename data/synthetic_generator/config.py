from datetime import date

# Project configuration
PROJECT_NAME = "ShopSphere"

# Historical data period
START_DATE = date(2025, 1, 1)
END_DATE = date(2026, 12, 31)

# Markets
COUNTRIES = ["DE", "NL"]

# Currency
CURRENCY = "EUR"

# Dataset sizes
NUM_CUSTOMERS = 15000
NUM_PRODUCTS = 1000
NUM_ORDERS = 150000
NUM_WEBSITE_EVENTS = 500000
NUM_SUPPORT_TICKETS = 15000

# Reproducibility
RANDOM_SEED = 42

# Output location
OUTPUT_DIR = "data/raw"