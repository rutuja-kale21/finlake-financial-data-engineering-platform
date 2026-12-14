
import os
import json
import logging
from datetime import datetime
from pathlib import Path

import requests
import pandas as pd
from dotenv import load_dotenv

# --------------------------------------------------
# 1. Load environment variables
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")

BASE_URL = "https://www.alphavantage.co/query"

# --------------------------------------------------
# 2. Configure logging
# --------------------------------------------------

LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    filename=LOG_DIR / "ingestion.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# --------------------------------------------------
# 3. Extract stock data from API
# --------------------------------------------------

def extract_stock_data(symbol):

    if not API_KEY:
        raise ValueError("API key missing. Check your .env file.")

    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "outputsize": "compact",
        "apikey": API_KEY
    }

    logging.info(f"Starting extraction for {symbol}")

    response = requests.get(
        BASE_URL,
        params=params,
        timeout=30
    )

    response.raise_for_status()

    data = response.json()

    # API can return error messages instead of stock data
    time_series_key = "Time Series (Daily)"

    if time_series_key not in data:
        raise ValueError(
            f"API did not return stock data: {data}"
        )

    logging.info(f"Successfully extracted {symbol}")

    return data


# --------------------------------------------------
# 4. Save original JSON in Bronze layer
# --------------------------------------------------

def save_bronze_data(data, symbol):

    ingestion_date = datetime.now().strftime("%Y-%m-%d")

    bronze_dir = (
        PROJECT_ROOT
        / "data"
        / "bronze"
        / "alpha_vantage"
        / f"symbol={symbol}"
        / f"ingestion_date={ingestion_date}"
    )

    bronze_dir.mkdir(parents=True, exist_ok=True)

    file_path = bronze_dir / "stock_data.json"

    with open(file_path, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=4)

    logging.info(f"Bronze data saved: {file_path}")

    return file_path


# --------------------------------------------------
# 5. Transform JSON into structured records
# --------------------------------------------------

def transform_stock_data(data, symbol):

    time_series = data["Time Series (Daily)"]

    df = pd.DataFrame.from_dict(
        time_series,
        orient="index"
    )

    df = df.reset_index()

    df = df.rename(columns={
        "index": "trade_date",
        "1. open": "open",
        "2. high": "high",
        "3. low": "low",
        "4. close": "close",
        "5. volume": "volume"
    })

    df["symbol"] = symbol

    df["trade_date"] = pd.to_datetime(df["trade_date"])

    numeric_columns = [
        "open",
        "high",
        "low",
        "close",
        "volume"
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="raise"
        )

    df = df[
        [
            "symbol",
            "trade_date",
            "open",
            "high",
            "low",
            "close",
            "volume"
        ]
    ]

    return df


# --------------------------------------------------
# 6. Save structured data in Silver layer
# --------------------------------------------------

def save_silver_data(df, symbol):

    silver_dir = PROJECT_ROOT / "data" / "silver" / "stock_prices"

    silver_dir.mkdir(parents=True, exist_ok=True)

    file_path = silver_dir / f"{symbol}_stock_prices.csv"

    df.to_csv(file_path, index=False)

    logging.info(f"Silver data saved: {file_path}")

    return file_path


# --------------------------------------------------
# 7. Main execution
# --------------------------------------------------

def main():

    symbol = "IBM"

    try:

        raw_data = extract_stock_data(symbol)

        bronze_path = save_bronze_data(
            raw_data,
            symbol
        )

        stock_df = transform_stock_data(
            raw_data,
            symbol
        )

        silver_path = save_silver_data(
            stock_df,
            symbol
        )

        print("\n========== FINLAKE INGESTION REPORT ==========")

        print(f"Stock Symbol : {symbol}")
        print(f"Records      : {len(stock_df)}")
        print(f"Bronze File  : {bronze_path}")
        print(f"Silver File  : {silver_path}")

        print("\nSample Records:")
        print(stock_df.head())

        print("\nData Quality:")
        print("Null Values:", stock_df.isnull().sum().sum())
        print("Duplicates:", stock_df.duplicated(
            subset=["symbol", "trade_date"]
        ).sum())

        print("\n========== PIPELINE SUCCESS ==========")

    except Exception as error:

        logging.exception("Pipeline failed")

        print(f"Pipeline failed: {error}")


if __name__ == "__main__":
    main()
