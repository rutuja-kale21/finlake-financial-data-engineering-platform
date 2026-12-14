import json
from pathlib import Path

file_path = Path(
    "data/bronze/alpha_vantage/stock_prices/"
    "ingestion_date=2026-12-12/raw_235418243869.json"
)

with open(file_path, "r", encoding="utf-8") as file:
    data = json.load(file)

print("Top-level keys:")
print(list(data.keys()))

print("\nTime Series type:")
print(type(data.get("Time Series (Daily)")))

print("\nFirst record:")
daily_data = data.get("Time Series (Daily)", {})

if isinstance(daily_data, dict):
    first_date = next(iter(daily_data), None)
    print(first_date)
    print(daily_data.get(first_date))