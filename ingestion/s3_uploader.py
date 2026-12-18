
import boto3
import logging

from pathlib import Path
from botocore.exceptions import ClientError


# --------------------------------------------------
# 1. Project configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"

BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"

BUCKET_NAME = "finlake-financial-data-837291"

AWS_REGION = "ap-southeast-2"


# --------------------------------------------------
# 2. Logging configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 3. Create S3 client
# --------------------------------------------------

s3_client = boto3.client(
    "s3",
    region_name=AWS_REGION
)


# --------------------------------------------------
# 4. Verify S3 bucket access
# --------------------------------------------------

def verify_s3_bucket():

    try:

        s3_client.head_bucket(
            Bucket=BUCKET_NAME
        )

        logger.info(
            f"S3 bucket access verified: {BUCKET_NAME}"
        )

    except ClientError:

        logger.exception(
            "Unable to access S3 bucket"
        )

        raise


# --------------------------------------------------
# 5. Generic folder upload function
# --------------------------------------------------

def upload_directory(local_dir, s3_prefix):

    if not local_dir.exists():

        logger.warning(
            f"Directory not found: {local_dir}"
        )

        return 0

    files = [
        file for file in local_dir.rglob("*")
        if file.is_file()
    ]

    if not files:

        logger.warning(
            f"No files found in {local_dir}"
        )

        return 0

    successful_uploads = 0

    for file_path in files:

        relative_path = file_path.relative_to(
            local_dir
        )

        s3_key = (
            f"{s3_prefix}/{relative_path.as_posix()}"
        )

        try:

            s3_client.upload_file(
                str(file_path),
                BUCKET_NAME,
                s3_key
            )

            successful_uploads += 1

            logger.info(
                f"Uploaded: {file_path.name} "
                f"-> s3://{BUCKET_NAME}/{s3_key}"
            )

        except ClientError:

            logger.exception(
                f"Failed to upload: {file_path}"
            )

    logger.info(
        f"{s3_prefix} upload completed: "
        f"{successful_uploads}/{len(files)} files"
    )

    return successful_uploads


# --------------------------------------------------
# 6. Upload Bronze layer
# --------------------------------------------------

def upload_bronze_to_s3():

    logger.info("Starting Bronze upload")

    return upload_directory(
        BRONZE_DIR,
        "bronze"
    )


# --------------------------------------------------
# 7. Upload Silver layer
# --------------------------------------------------

def upload_silver_to_s3():

    logger.info("Starting Silver upload")

    return upload_directory(
        SILVER_DIR,
        "silver"
    )


# --------------------------------------------------
# 8. Main execution
# --------------------------------------------------

def main():

    logger.info("=" * 50)
    logger.info("FinLake S3 Upload Pipeline Started")
    logger.info("=" * 50)

    verify_s3_bucket()

    bronze_count = upload_bronze_to_s3()

    silver_count = upload_silver_to_s3()

    logger.info("=" * 50)
    logger.info("FinLake S3 Upload Summary")
    logger.info(f"Bronze files uploaded: {bronze_count}")
    logger.info(f"Silver files uploaded: {silver_count}")
    logger.info("=" * 50)


# --------------------------------------------------
# 9. Entry point
# --------------------------------------------------

if __name__ == "__main__":
    main()
