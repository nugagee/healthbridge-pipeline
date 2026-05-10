# config/settings.py
import os
from typing import Optional

from dotenv import load_dotenv

load_dotenv()


def _env_int(key: str, default: int) -> int:
    """Like int(os.getenv) but treats missing or blank env as default."""
    raw = os.getenv(key)
    if raw is None or str(raw).strip() == "":
        return default
    return int(raw)


def _env_str(key: str) -> Optional[str]:
    """Trim whitespace, CR/LF, and surrounding quotes from .env values."""
    raw = os.getenv(key)
    if raw is None:
        return None
    s = raw.strip().strip('"').strip("'")
    s = s.replace("\r", "").replace("\n", "")
    return s if s else None


def _normalize_db_host(raw: Optional[str]) -> Optional[str]:
    """
    Host must be a bare hostname (e.g. db.xxxxx.supabase.co), not a URL.
    Fixes common .env mistakes that break DNS (nodename nor servname provided).
    """
    if raw is None:
        return None
    h = raw.strip().strip('"').strip("'").replace("\r", "").replace("\n", "")
    for prefix in ("https://", "http://"):
        if h.lower().startswith(prefix):
            h = h[len(prefix) :]
    # drop path or port if pasted as URL
    h = h.split("/")[0].split("?")[0]
    if ":" in h and not h.startswith("["):  # not IPv6
        host_part, maybe_port = h.rsplit(":", 1)
        if maybe_port.isdigit():
            h = host_part
    return h.strip() or None


def _normalize_athena_output(raw: Optional[str], bucket: str) -> str:
    """
    Athena expects s3_output like s3://bucket/prefix/ (trailing slash).
    Bare s3://bucket (no prefix) commonly triggers 'Unable to verify/create output bucket'.
    """
    default = f"s3://{bucket}/athena-results/"
    if raw is None or str(raw).strip() == "":
        return default
    s = str(raw).strip().strip('"').strip("'").replace("\r", "").replace("\n", "")
    if not s.lower().startswith("s3://"):
        s = f"s3://{s.lstrip('/')}"
    without_scheme = s[5:]
    parts = without_scheme.split("/", 1)
    bucket_in_uri = parts[0].strip()
    prefix = parts[1].strip().strip("/") if len(parts) > 1 else ""
    if not prefix:
        s = f"s3://{bucket_in_uri}/athena-results/"
    else:
        s = f"s3://{bucket_in_uri}/{prefix}"
    if not s.endswith("/"):
        s += "/"
    return s


# PostgreSQL
_db_host = _normalize_db_host(os.getenv("DB_HOST"))
DB_CONFIG = {
    "host": _db_host,
    "port": _env_int("DB_PORT", 5432),
    "dbname": _env_str("DB_NAME"),
    "user": _env_str("DB_USER"),
    "password": _env_str("DB_PASSWORD"),
}

# AWS
AWS_PROFILE = os.getenv("AWS_PROFILE", "healthbridge")
AWS_REGION = os.getenv("AWS_REGION", "eu-west-1")
S3_BUCKET = os.getenv("S3_BUCKET", "healthbridge-data-lake-olajide")
ATHENA_OUTPUT = _normalize_athena_output(os.getenv("ATHENA_OUTPUT"), S3_BUCKET)

S3_LANDING_PREFIX = os.getenv("S3_LANDING_PREFIX", "landing/")
S3_PROCESSED_PREFIX = os.getenv("S3_PROCESSED_PREFIX", "processed/")
# overwrite_partitions deletes existing keys in touched partitions → needs s3:DeleteObject on processed/*
# Use "append" if IAM cannot grant DeleteObject (repeated runs add extra files under the same partitions).
_RAW_WRITE_MODE = (os.getenv("S3_PROCESSED_WRITE_MODE") or "overwrite_partitions").strip().lower()
S3_PROCESSED_WRITE_MODE = (
    _RAW_WRITE_MODE
    if _RAW_WRITE_MODE in ("overwrite_partitions", "overwrite", "append")
    else "overwrite_partitions"
)

S3_LANDING_PATH = f"s3://{S3_BUCKET}/{S3_LANDING_PREFIX}"
S3_PROCESSED_PATH = f"s3://{S3_BUCKET}/{S3_PROCESSED_PREFIX}"

# Glue: store_parquet_metadata mode. "overwrite" deletes existing partitions (needs glue:BatchDeletePartition).
# Use "append" if IAM denies partition deletes (may leave stale partition metadata until table is recreated).
# Default append: avoids glue:BatchDeletePartition (often denied on pipeline users).
_RAW_GLUE_MODE = (os.getenv("GLUE_STORE_MODE") or "append").strip().lower()
GLUE_STORE_MODE = _RAW_GLUE_MODE if _RAW_GLUE_MODE in ("overwrite", "append") else "append"
