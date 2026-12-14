
import json
from pathlib import Path

file_path = Path(
    "data/bronze/alpha_vantage/stock_prices/"
    "ingestion_date=2026-12-12/raw_235418243869.json"
)

with open(file_path, "r", encoding="utf-8") as file:
    data = json.load(file)

print("Top-level JSON keys:")
print(list(data.keys()))

print("\nMetadata:")
print(data.get("Meta Data"))

print("\nFirst stock price record:")
time_series = data.get("Time Series (Daily)", {})

first_date = next(iter(time_series))
print("Date:", first_date)
print("Record:", time_series[first_date])