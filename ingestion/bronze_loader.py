
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def save_to_bronze(data, source, dataset):

    ingestion_date = datetime.now(
        timezone.utc
    ).strftime("%Y-%m-%d")

    output_dir = (
        ROOT / "data" / "bronze" /
        source / dataset /
        f"ingestion_date={ingestion_date}"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%H%M%S%f")

    output_file = output_dir / f"raw_{timestamp}.json"

    with open(output_file, "w", encoding="utf-8") as file:

        json.dump(
            data,
            file,
            indent=2,
            default=str
        )

    print(f"Bronze file saved: {output_file}")

    return output_file
