
import sys
import os
import json
import csv
import logging

from pathlib import Path
from datetime import date
from decimal import Decimal, InvalidOperation

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DateType,
    DecimalType
)
from pyspark.sql.functions import col, count, when


# --------------------------------------------------
# 1. Project configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "sec_edgar"
    / "company_facts"
)

SILVER_DIR = (
    PROJECT_ROOT
    / "data"
    / "silver"
    / "sec_financials"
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
            LOG_DIR / "sec_financials.log"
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
# 4. Find latest Bronze JSON
# --------------------------------------------------

def get_latest_bronze_file():

    if not BRONZE_DIR.exists():
        raise FileNotFoundError(
            f"SEC Bronze directory not found: {BRONZE_DIR}"
        )

    files = list(BRONZE_DIR.rglob("*.json"))

    if not files:
        raise FileNotFoundError(
            "No SEC JSON files found"
        )

    latest_file = max(
        files,
        key=lambda file: file.stat().st_mtime
    )

    logger.info(
        f"Latest SEC Bronze file: {latest_file}"
    )

    return latest_file


# --------------------------------------------------
# 5. Read SEC JSON
# --------------------------------------------------

def read_sec_json(file_path):

    logger.info("Reading SEC Company Facts JSON")

    with open(
        file_path,
        "r",
        encoding="utf-8"
    ) as file:

        data = json.load(file)

    if "facts" not in data:
        raise ValueError(
            "SEC JSON does not contain facts"
        )

    company_name = data.get("entityName")
    cik = data.get("cik")

    logger.info(f"Company: {company_name}")
    logger.info(f"CIK: {cik}")

    return data


# --------------------------------------------------
# 6. Define Silver schema
# --------------------------------------------------

def get_sec_schema():

    return StructType([

        StructField("cik", StringType(), False),

        StructField("company_name", StringType(), True),

        StructField("taxonomy", StringType(), False),

        StructField("concept", StringType(), False),

        StructField("label", StringType(), True),

        StructField("unit", StringType(), False),

        StructField("start_date", DateType(), True),

        StructField("end_date", DateType(), True),

        StructField(
            "value",
            DecimalType(38, 6),
            True
        ),

        StructField("fiscal_year", IntegerType(), True),

        StructField("fiscal_period", StringType(), True),

        StructField("form", StringType(), True),

        StructField("filed_date", DateType(), True),

        StructField("accession_number", StringType(), True),

        StructField("frame", StringType(), True)

    ])


# --------------------------------------------------
# 7. Convert SEC dates
# --------------------------------------------------

def parse_date(value):

    if not value:
        return None

    try:
        return date.fromisoformat(value)

    except (ValueError, TypeError):
        return None


# --------------------------------------------------
# 8. Convert financial values
# --------------------------------------------------

def parse_decimal(value):

    if value is None:
        return None

    try:
        return Decimal(str(value))

    except (InvalidOperation, ValueError, TypeError):
        return None


# --------------------------------------------------
# 9. Flatten SEC financial facts
# --------------------------------------------------

def flatten_sec_facts(data):

    logger.info("Flattening SEC financial facts")

    company_name = data.get("entityName", "Unknown")

    cik = str(data.get("cik", ""))

    all_facts = data.get("facts", {})

    records = []

    for taxonomy, concepts in all_facts.items():

        logger.info(
            f"Processing taxonomy: {taxonomy}"
        )

        for concept_name, concept_data in concepts.items():

            label = concept_data.get("label")

            units = concept_data.get("units", {})

            for unit_name, observations in units.items():

                for observation in observations:

                    record = {

                        "cik": cik,

                        "company_name": company_name,

                        "taxonomy": taxonomy,

                        "concept": concept_name,

                        "label": label,

                        "unit": unit_name,

                        "start_date": parse_date(
                            observation.get("start")
                        ),

                        "end_date": parse_date(
                            observation.get("end")
                        ),

                        "value": parse_decimal(
                            observation.get("val")
                        ),

                        "fiscal_year": observation.get("fy"),

                        "fiscal_period": observation.get("fp"),

                        "form": observation.get("form"),

                        "filed_date": parse_date(
                            observation.get("filed")
                        ),

                        "accession_number": observation.get(
                            "accn"
                        ),

                        "frame": observation.get("frame")

                    }

                    records.append(record)

    logger.info(
        f"Total SEC observations extracted: {len(records)}"
    )

    return records


# --------------------------------------------------
# 10. Create Spark session
# --------------------------------------------------

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("FinLake-SEC-Financials-Silver")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "SEC Silver Spark session created"
    )

    return spark


# --------------------------------------------------
# 11. Transform and validate
# --------------------------------------------------

def transform_sec_data(spark, records):

    schema = get_sec_schema()

    sec_df = spark.createDataFrame(
        records,
        schema=schema
    )

    logger.info("SEC Spark DataFrame created")

    sec_df.printSchema()

    initial_count = sec_df.count()

    logger.info(
        f"Records before deduplication: {initial_count}"
    )

    # Identify duplicates using reporting identity
    duplicate_columns = [
        "cik",
        "taxonomy",
        "concept",
        "unit",
        "start_date",
        "end_date",
        "value",
        "form",
        "filed_date",
        "accession_number",
        "frame"
    ]

    silver_df = sec_df.dropDuplicates(
        duplicate_columns
    )

    after_dedup_count = silver_df.count()

    logger.info(
        f"Records after deduplication: {after_dedup_count}"
    )

    # Required-field validation
    invalid_condition = (
        col("cik").isNull()
        | col("taxonomy").isNull()
        | col("concept").isNull()
        | col("unit").isNull()
        | col("value").isNull()
    )

    invalid_count = silver_df.filter(
        invalid_condition
    ).count()

    logger.info(
        f"Invalid records identified: {invalid_count}"
    )

    silver_df = silver_df.filter(
        ~invalid_condition
    )

    # Add a simple reporting-date ordering
    silver_df = silver_df.orderBy(
        col("end_date").desc_nulls_last(),
        col("concept")
    )

    final_count = silver_df.count()

    logger.info(
        f"Final valid SEC records: {final_count}"
    )

    return silver_df


# --------------------------------------------------
# 12. Save Silver dataset
# --------------------------------------------------

def save_silver_data(silver_df):

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = (
        SILVER_DIR / "sec_financial_facts.csv"
    )

    # Local MVP workaround for Windows Hadoop output issues.
    # Collect is suitable only for a dataset that fits in driver memory.

    rows = silver_df.collect()

    with open(
        output_file,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "cik",
            "company_name",
            "taxonomy",
            "concept",
            "label",
            "unit",
            "start_date",
            "end_date",
            "value",
            "fiscal_year",
            "fiscal_period",
            "form",
            "filed_date",
            "accession_number",
            "frame"
        ])

        for row in rows:

            writer.writerow([
                row["cik"],
                row["company_name"],
                row["taxonomy"],
                row["concept"],
                row["label"],
                row["unit"],
                row["start_date"],
                row["end_date"],
                row["value"],
                row["fiscal_year"],
                row["fiscal_period"],
                row["form"],
                row["filed_date"],
                row["accession_number"],
                row["frame"]
            ])

    logger.info(
        f"SEC Silver CSV created: {output_file}"
    )

    print(
        f"\nSEC Silver CSV created: {output_file}"
    )


# --------------------------------------------------
# 13. Main pipeline
# --------------------------------------------------

def main():

    spark = None

    try:

        logger.info("=" * 60)

        logger.info(
            "FinLake SEC Financials Silver Pipeline Started"
        )

        logger.info("=" * 60)

        # Step 1: Locate Bronze file
        bronze_file = get_latest_bronze_file()

        # Step 2: Read raw JSON
        data = read_sec_json(bronze_file)

        # Step 3: Flatten nested financial facts
        records = flatten_sec_facts(data)

        if not records:
            raise ValueError(
                "No SEC financial observations found"
            )

        # Step 4: Create Spark session
        spark = create_spark_session()

        # Step 5: Transform and validate
        silver_df = transform_sec_data(
            spark,
            records
        )

        # Step 6: Display sample
        print("\nSEC Silver Data Sample:")

        silver_df.show(10, truncate=False)

        # Step 7: Save CSV
        save_silver_data(silver_df)

        logger.info("=" * 60)

        logger.info(
            "SEC Silver Pipeline Completed Successfully"
        )

        logger.info("=" * 60)

    except Exception:

        logger.exception(
            "SEC Silver pipeline failed"
        )

        raise

    finally:

        if spark is not None:

            spark.stop()

            logger.info(
                "SEC Spark session stopped"
            )


# --------------------------------------------------
# 14. Entry point
# --------------------------------------------------

if __name__ == "__main__":
    main()
