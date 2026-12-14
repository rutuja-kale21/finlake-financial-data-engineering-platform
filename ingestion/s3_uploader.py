
import boto3
import logging
from pathlib import Path

# --------------------------------------------------
# 1. Project configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"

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
# 4. Upload files to S3
# --------------------------------------------------

def upload_bronze_to_s3():

    if not BRONZE_DIR.exists():
        raise FileNotFoundError(
            f"Bronze directory not found: {BRONZE_DIR}"
        )

    files = list(BRONZE_DIR.rglob("*"))

    files = [file for file in files if file.is_file()]

    if not files:
        logger.warning("No files found in Bronze directory.")
        return

    successful_uploads = 0

    for file_path in files:

        relative_path = file_path.relative_to(BRONZE_DIR)

        s3_key = f"bronze/{relative_path.as_posix()}"

        try:
            s3_client.upload_file(
                str(file_path),
                BUCKET_NAME,
                s3_key
            )

            successful_uploads += 1

            logger.info(
                f"Uploaded: {file_path.name} -> s3://{BUCKET_NAME}/{s3_key}"
            )

        except Exception:
            logger.exception(
                f"Failed to upload: {file_path}"
            )

    logger.info(
        f"Upload completed: {successful_uploads}/{len(files)} files"
    )


# --------------------------------------------------
# 5. Execute pipeline
# --------------------------------------------------

if __name__ == "__main__":
    upload_bronze_to_s3()
