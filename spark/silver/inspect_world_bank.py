
import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "world_bank"
)

# Find all JSON files
files = list(BRONZE_DIR.rglob("*.json"))

if not files:
    raise FileNotFoundError(
        f"No World Bank JSON files found: {BRONZE_DIR}"
    )

# Select latest file
latest_file = max(
    files,
    key=lambda file: file.stat().st_mtime
)

print("Latest Bronze file:", latest_file)

# Read JSON
with open(
    latest_file,
    "r",
    encoding="utf-8"
) as file:
    data = json.load(file)

print("\nTop-level data type:", type(data).__name__)

# World Bank API generally returns metadata + observations
if isinstance(data, list):

    print("\nTop-level list length:", len(data))

    if len(data) > 0:
        print("\nMetadata:")
        print(json.dumps(data[0], indent=2))

    if len(data) > 1:

        records = data[1] or []

        print("\nTotal observations:", len(records))

        if records:
            print("\nFirst observation:")
            print(json.dumps(records[0], indent=2))

            print("\nObservation fields:")
            print(list(records[0].keys()))

elif isinstance(data, dict):

    print("\nTop-level keys:")
    print(list(data.keys()))

    print("\nSample data:")
    print(json.dumps(data, indent=2)[:3000])

else:
    print("Unexpected JSON structure")
