
import os
import sys
import json
import csv
import logging

from pathlib import Path
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    DateType,
    DoubleType,
    LongType
)
from pyspark.sql.functions import col, count, when


# --------------------------------------------------
# 1. Project paths
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "alpha_vantage"
    / "stock_prices"
)

SILVER_DIR = (
    PROJECT_ROOT
    / "data"
    / "silver"
    / "stock_prices"
)


# --------------------------------------------------
# 2. Logging configuration
# --------------------------------------------------

LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "stock_prices.log"),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 3. Configure Python executable for PySpark
# --------------------------------------------------

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# --------------------------------------------------
# 4. Find latest Bronze JSON file
# --------------------------------------------------

def get_latest_bronze_file():

    if not BRONZE_DIR.exists():
        raise FileNotFoundError(
            f"Bronze directory not found: {BRONZE_DIR}"
        )

    json_files = list(BRONZE_DIR.rglob("*.json"))

    if not json_files:
        raise FileNotFoundError(
            f"No JSON files found in: {BRONZE_DIR}"
        )

    latest_file = max(
        json_files,
        key=lambda file: file.stat().st_mtime
    )

    logger.info(f"Latest Bronze file: {latest_file}")

    return latest_file


# --------------------------------------------------
# 5. Read raw JSON and extract stock records
# --------------------------------------------------

def extract_stock_records(file_path):

    logger.info("Reading Bronze JSON data")

    with open(file_path, "r", encoding="utf-8") as file:
        raw_data = json.load(file)

    time_series = raw_data.get("Time Series (Daily)")

    if not time_series:
        raise ValueError(
            "Time Series (Daily) not found in the JSON file"
        )

    records = []

    for trade_date, values in time_series.items():

        record = {
            "trade_date": datetime.strptime(
                trade_date, "%Y-%m-%d"
            ).date(),

            "open": float(values["1. open"]),
            "high": float(values["2. high"]),
            "low": float(values["3. low"]),
            "close": float(values["4. close"]),
            "volume": int(values["5. volume"])
        }

        records.append(record)

    logger.info(
        f"Total raw stock records extracted: {len(records)}"
    )

    return records


# --------------------------------------------------
# 6. Define explicit Spark schema
# --------------------------------------------------

def get_stock_schema():

    return StructType([
        StructField("trade_date", DateType(), True),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True)
    ])


# --------------------------------------------------
# 7. Create Spark session
# --------------------------------------------------

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("FinLake-Stock-Prices-Silver")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark session created successfully")

    return spark


# --------------------------------------------------
# 8. Transform and validate stock data
# --------------------------------------------------

def transform_stock_data(spark, records):

    schema = get_stock_schema()

    stock_df = spark.createDataFrame(
        records,
        schema=schema
    )

    logger.info("Spark DataFrame created successfully")

    logger.info("Bronze DataFrame schema:")
    stock_df.printSchema()

    logger.info(
        f"Records before transformation: {stock_df.count()}"
    )

    # Remove duplicate trading dates
    silver_df = stock_df.dropDuplicates(
        ["trade_date"]
    )

    # Count invalid records
    invalid_condition = (
        col("trade_date").isNull()
        | col("open").isNull()
        | col("high").isNull()
        | col("low").isNull()
        | col("close").isNull()
        | col("volume").isNull()
        | (col("open") <= 0)
        | (col("high") <= 0)
        | (col("low") <= 0)
        | (col("close") <= 0)
        | (col("volume") < 0)
        | (col("high") < col("low"))
    )

    invalid_count = silver_df.filter(
        invalid_condition
    ).count()

    logger.info(
        f"Invalid records identified: {invalid_count}"
    )

    # Keep only valid records
    silver_df = silver_df.filter(
        ~invalid_condition
    )

    # Sort by trading date
    silver_df = silver_df.orderBy(
        col("trade_date").desc()
    )

    logger.info(
        f"Valid Silver records: {silver_df.count()}"
    )

    logger.info("Silver DataFrame schema:")
    silver_df.printSchema()

    return silver_df


# --------------------------------------------------
# 9. Save Silver DataFrame as CSV
# --------------------------------------------------

def save_silver_data(silver_df):

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = SILVER_DIR / "stock_prices.csv"

    # Local MVP workaround:
    # Collect records to the driver and write using Python CSV.
    # Suitable for this small 100-record dataset,
    # not for large production datasets.

    rows = silver_df.collect()

    with open(
        output_file,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "trade_date",
            "open",
            "high",
            "low",
            "close",
            "volume"
        ])

        for row in rows:

            writer.writerow([
                row["trade_date"],
                row["open"],
                row["high"],
                row["low"],
                row["close"],
                row["volume"]
            ])

    logger.info(
        f"Silver data saved successfully: {output_file}"
    )

    print(f"\nSilver CSV created: {output_file}")


# --------------------------------------------------
# 10. Main execution
# --------------------------------------------------

def main():

    spark = None

    try:

        logger.info("=" * 60)
        logger.info("FinLake Stock Prices Silver Pipeline Started")
        logger.info("=" * 60)

        # Step 1: Find latest Bronze file
        bronze_file = get_latest_bronze_file()

        # Step 2: Extract records
        records = extract_stock_records(bronze_file)

        # Step 3: Create Spark session
        spark = create_spark_session()

        # Step 4: Transform and validate
        silver_df = transform_stock_data(
            spark,
            records
        )

        # Step 5: Display output
        print("\nTop 10 Silver Records:")

        silver_df.show(10, truncate=False)

        # Step 6: Save Silver data
        save_silver_data(silver_df)

        logger.info("=" * 60)
        logger.info("Silver Pipeline Completed Successfully")
        logger.info("=" * 60)

    except Exception:

        logger.exception(
            "Silver pipeline failed"
        )

        raise

    finally:

        if spark is not None:
            spark.stop()

            logger.info(
                "Spark session stopped"
            )


# --------------------------------------------------
# 11. Entry point
# --------------------------------------------------

if __name__ == "__main__":
    main()
