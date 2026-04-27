"""S3 cache backend. First-writer-wins via ``IfNoneMatch="*"``."""

from __future__ import annotations

import boto3
import structlog
from botocore.config import Config
from botocore.exceptions import ClientError
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

log = structlog.get_logger(__name__)

# Error codes that are NORMAL outcomes, not transient failures. Never retried.
_NON_RETRYABLE_CODES = frozenset({"PreconditionFailed", "NoSuchKey", "404"})


def _is_retryable(exc: BaseException) -> bool:
    """Retry on ``ClientError`` unless the code is a known normal outcome."""
    if not isinstance(exc, ClientError):
        # Transport-level boto exceptions (EndpointConnectionError, etc.) subclass
        # Exception, not ClientError. Let tenacity retry them.
        return True
    code = exc.response.get("Error", {}).get("Code", "")
    return code not in _NON_RETRYABLE_CODES


_retry = retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, max=10),
    retry=retry_if_exception(_is_retryable),
    reraise=True,
)


class S3Backend:
    """S3-backed cache. One object per cache key under ``prefix``."""

    def __init__(self, bucket: str, prefix: str, region: str) -> None:
        self.bucket = bucket
        self.prefix = prefix
        # Disable botocore's own retry layer; tenacity is the single source of truth
        # on retry policy (3 attempts, exponential backoff). Stacking both layers
        # gave up to 9 attempts total and made backoff tuning ambiguous.
        self._client = boto3.client(
            "s3",
            config=Config(
                region_name=region,
                retries={"max_attempts": 1, "mode": "standard"},
            ),
        )

    def _key(self, key: str) -> str:
        return f"{self.prefix}{key}"

    @_retry
    def get(self, key: str) -> bytes | None:
        try:
            resp = self._client.get_object(Bucket=self.bucket, Key=self._key(key))
            return resp["Body"].read()
        except self._client.exceptions.NoSuchKey:
            return None
        except ClientError as exc:
            # S3 sometimes surfaces a missing object as a generic 404 rather than
            # the typed NoSuchKey exception; treat both as a miss.
            if exc.response.get("Error", {}).get("Code") in _NON_RETRYABLE_CODES:
                return None
            raise

    @_retry
    def put(self, key: str, data: bytes) -> None:
        try:
            self._client.put_object(
                Bucket=self.bucket,
                Key=self._key(key),
                Body=data,
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "PreconditionFailed":
                log.info("s3_put_lost_race", key=key)
                return
            raise

    @_retry
    def has(self, key: str) -> bool:
        try:
            self._client.head_object(Bucket=self.bucket, Key=self._key(key))
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in _NON_RETRYABLE_CODES:
                return False
            raise
