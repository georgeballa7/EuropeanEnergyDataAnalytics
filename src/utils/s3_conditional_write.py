"""Write an S3 object once, even when jobs retry concurrently."""

from botocore.exceptions import ClientError


def put_s3_object_once(s3_client, **params) -> bool:
    """Return whether the object was created. Retry S3 conditional conflicts."""
    for attempt in range(3):
        try:
            s3_client.put_object(IfNoneMatch="*", **params)
            return True
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in {"PreconditionFailed", "412"}:
                return False
            if code != "ConditionalRequestConflict" or attempt == 2:
                raise
