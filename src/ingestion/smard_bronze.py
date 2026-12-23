"""Store validated, byte-for-byte SMARD CSV exports by delivery date and hash."""

import base64
import hashlib
import logging
from datetime import date, datetime, timedelta, timezone

from botocore.exceptions import ClientError

from src.ingestion.smard_client import EXPORTS, SmardClient, parse_smard_csv

logger = logging.getLogger(__name__)


class SmardBronzeWriter:
    """Create each source version at most once using a conditional S3 write."""

    def __init__(self, bucket_name: str, s3_client):
        self.bucket_name = bucket_name
        self.s3 = s3_client

    def store(
        self, dataset: str, delivery_date: date, content: bytes, retrieved_at: datetime,
    ) -> str:
        source = EXPORTS[dataset]
        if retrieved_at.utcoffset() is None:
            raise ValueError("retrieved_at must include a time zone")
        digest = hashlib.sha256(content)
        key = f"bronze/smard/{dataset}/delivery_date={delivery_date.isoformat()}/{digest.hexdigest()}.csv"
        uri = f"s3://{self.bucket_name}/{key}"
        for attempt in range(3):
            try:
                self.s3.put_object(
                    Bucket=self.bucket_name,
                    Key=key,
                    Body=content,
                    ContentType="text/csv; charset=utf-8",
                    ChecksumSHA256=base64.b64encode(digest.digest()).decode("ascii"),
                    IfNoneMatch="*",
                    Metadata={
                        "source": "smard",
                        "dataset": dataset,
                        "area": source.area,
                        "sha256": digest.hexdigest(),
                        "retrieved-at-utc": retrieved_at.astimezone(timezone.utc).isoformat(),
                    },
                )
                logger.info("Stored SMARD version %s", uri)
                return uri
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                if code in {"PreconditionFailed", "412"}:
                    logger.info("Reused SMARD version %s", uri)
                    return uri
                if code != "ConditionalRequestConflict" or attempt == 2:
                    raise


def ingest_smard_day(
    delivery_date: date, client: SmardClient, writer: SmardBronzeWriter,
) -> dict[str, str]:
    """Validate all five daily exports before archiving each original CSV."""
    end = delivery_date + timedelta(days=1)
    exports = {}
    for dataset in EXPORTS:
        content = client.fetch_csv(dataset, delivery_date, end)
        retrieved_at = datetime.now(timezone.utc)
        parse_smard_csv(dataset, content, delivery_date, end)
        exports[dataset] = (content, retrieved_at)

    return {
        dataset: writer.store(dataset, delivery_date, content, retrieved_at)
        for dataset, (content, retrieved_at) in exports.items()
    }
