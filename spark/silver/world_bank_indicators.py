
import os
import sys
import json
import csv
import logging

from pathlib import Path
from decimal import Decimal, InvalidOperation

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType
)
from pyspark.sql.functions import col, when, lit


# --------------------------------------------------
# 1. Project configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "world_bank"
    / "economic_indicators"
)

SILVER_DIR = (
    PROJECT_ROOT
    / "data"
    / "silver"
    / "world_bank"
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
        logging.FileHandler(
            LOG_DIR / "world_bank_indicators.log"
        ),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 3. PySpark Python configuration
# --------------------------------------------------

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# --------------------------------------------------
# 4. Find latest Bronze JSON file
# --------------------------------------------------

def get_latest_bronze_file():

    if not BRONZE_DIR.exists():
        raise FileNotFoundError(
            f"World Bank Bronze directory not found: {BRONZE_DIR}"
        )

    files = list(BRONZE_DIR.rglob("*.json"))

    if not files:
        raise FileNotFoundError(
            "No World Bank JSON files found"
        )

    latest_file = max(
        files,
        key=lambda file: file.stat().st_mtime
    )

    logger.info(
        f"Latest Bronze file: {latest_file}"
    )

    return latest_file


# --------------------------------------------------
# 5. Read Bronze JSON
# --------------------------------------------------

def read_world_bank_json(file_path):

    logger.info("Reading World Bank Bronze JSON")

    with open(
        file_path,
        "r",
        encoding="utf-8"
    ) as file:

        data = json.load(file)

    expected_indicators = [
        "GDP",
        "INFLATION",
        "UNEMPLOYMENT"
    ]

    for indicator in expected_indicators:

        if indicator not in data:
            raise ValueError(
                f"Missing indicator in JSON: {indicator}"
            )

    return data


# --------------------------------------------------
# 6. Define Silver schema
# --------------------------------------------------

def get_world_bank_schema():

    return StructType([

        StructField(
            "country_id",
            StringType(),
            True
        ),

        StructField(
            "country_name",
            StringType(),
            True
        ),

        StructField(
            "country_iso3_code",
            StringType(),
            True
        ),

        StructField(
            "indicator_code",
            StringType(),
            False
        ),

        StructField(
            "indicator_name",
            StringType(),
            True
        ),

        StructField(
            "year",
            IntegerType(),
            False
        ),

        StructField(
            "value",
            DecimalType(38, 6),
            True
        ),

        StructField(
            "unit",
            StringType(),
            True
        ),

        StructField(
            "observation_status",
            StringType(),
            True
        ),

        StructField(
            "decimal_places",
            IntegerType(),
            True
        )

    ])


# --------------------------------------------------
# 7. Convert values safely
# --------------------------------------------------

def parse_decimal(value):

    if value is None:
        return None

    try:
        return Decimal(str(value))

    except (InvalidOperation, ValueError, TypeError):
        return None


def parse_integer(value):

    if value is None:
        return None

    try:
        return int(value)

    except (ValueError, TypeError):
        return None


# --------------------------------------------------
# 8. Flatten World Bank observations
# --------------------------------------------------

def flatten_world_bank_data(data):

    logger.info(
        "Flattening World Bank indicator data"
    )

    records = []

    for indicator_group, observations in data.items():

        logger.info(
            f"Processing indicator: {indicator_group}"
        )

        if observations is None:
            continue

        for observation in observations:

            indicator = observation.get(
                "indicator", {}
            )

            country = observation.get(
                "country", {}
            )

            record = {

                "country_id": country.get("id"),

                "country_name": country.get("value"),

                "country_iso3_code": observation.get(
                    "countryiso3code"
                ),

                "indicator_code": indicator.get("id"),

                "indicator_name": indicator.get("value"),

                "year": parse_integer(
                    observation.get("date")
                ),

                "value": parse_decimal(
                    observation.get("value")
                ),

                "unit": observation.get("unit"),

                "observation_status": observation.get(
                    "obs_status"
                ),

                "decimal_places": parse_integer(
                    observation.get("decimal")
                )

            }

            records.append(record)

    logger.info(
        f"Total observations extracted: {len(records)}"
    )

    return records


# --------------------------------------------------
# 9. Create Spark session
# --------------------------------------------------

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("FinLake-WorldBank-Silver")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "World Bank Spark session created"
    )

    return spark


# --------------------------------------------------
# 10. Transform and validate
# --------------------------------------------------

def transform_world_bank_data(spark, records):

    schema = get_world_bank_schema()

    world_bank_df = spark.createDataFrame(
        records,
        schema=schema
    )

    logger.info(
        "World Bank Spark DataFrame created"
    )

    world_bank_df.printSchema()

    initial_count = world_bank_df.count()

    logger.info(
        f"Records before deduplication: {initial_count}"
    )

    # Identify records using their natural business key
    duplicate_columns = [
        "country_id",
        "indicator_code",
        "year"
    ]

    silver_df = world_bank_df.dropDuplicates(
        duplicate_columns
    )

    logger.info(
        f"Records after deduplication: {silver_df.count()}"
    )

    # Required-field validation
    invalid_condition = (
        col("country_id").isNull()
        | col("indicator_code").isNull()
        | col("year").isNull()
        | (col("year") <= 0)
    )

    invalid_count = silver_df.filter(
        invalid_condition
    ).count()

    logger.info(
        f"Invalid records identified: {invalid_count}"
    )

    # Remove structurally invalid records
    silver_df = silver_df.filter(
        ~invalid_condition
    )

    # Add observation availability status.
    # Null values are preserved, not converted to zero.
    silver_df = silver_df.withColumn(
        "observation_status",
        when(
            col("value").isNull(),
            lit("MISSING")
        ).otherwise(
            lit("AVAILABLE")
        )
    )

    # Sort records
    silver_df = silver_df.orderBy(
        col("indicator_code"),
        col("country_id"),
        col("year").desc()
    )

    final_count = silver_df.count()

    logger.info(
        f"Final Silver records: {final_count}"
    )

    return silver_df


# --------------------------------------------------
# 11. Save Silver dataset
# --------------------------------------------------

def save_silver_data(silver_df):

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = (
        SILVER_DIR / "world_bank_indicators.csv"
    )

    # Local MVP workaround for Windows Hadoop output.
    # Use only when the dataset fits in driver memory.

    rows = silver_df.collect()

    with open(
        output_file,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "country_id",
            "country_name",
            "country_iso3_code",
            "indicator_code",
            "indicator_name",
            "year",
            "value",
            "unit",
            "observation_status",
            "decimal_places"
        ])

        for row in rows:

            writer.writerow([
                row["country_id"],
                row["country_name"],
                row["country_iso3_code"],
                row["indicator_code"],
                row["indicator_name"],
                row["year"],
                row["value"],
                row["unit"],
                row["observation_status"],
                row["decimal_places"]
            ])

    logger.info(
        f"Silver CSV saved: {output_file}"
    )

    print(
        f"\nWorld Bank Silver CSV created: {output_file}"
    )


# --------------------------------------------------
# 12. Main pipeline
# --------------------------------------------------

def main():

    spark = None

    try:

        logger.info("=" * 60)

        logger.info(
            "FinLake World Bank Silver Pipeline Started"
        )

        logger.info("=" * 60)

        # Step 1: Find Bronze file
        bronze_file = get_latest_bronze_file()

        # Step 2: Read JSON
        data = read_world_bank_json(bronze_file)

        # Step 3: Flatten observations
        records = flatten_world_bank_data(data)

        if not records:
            raise ValueError(
                "No World Bank observations found"
            )

        # Step 4: Create Spark session
        spark = create_spark_session()

        # Step 5: Transform and validate
        silver_df = transform_world_bank_data(
            spark,
            records
        )

        # Step 6: Display sample
        print("\nWorld Bank Silver Data Sample:")

        silver_df.show(10, truncate=False)

        # Step 7: Save output
        save_silver_data(silver_df)

        logger.info("=" * 60)

        logger.info(
            "World Bank Silver Pipeline Completed Successfully"
        )

        logger.info("=" * 60)

    except Exception:

        logger.exception(
            "World Bank Silver pipeline failed"
        )

        raise

    finally:

        if spark is not None:

            spark.stop()

            logger.info(
                "World Bank Spark session stopped"
            )


# --------------------------------------------------
# 13. Entry point
# --------------------------------------------------

if __name__ == "__main__":
    main()

