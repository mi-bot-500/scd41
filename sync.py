
import hashlib
import io
import math
import os
import time
import urllib.parse
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from botocore.exceptions import ClientError


# ============================================================
# CONFIGURATION
# ============================================================

def env(name: str, default: str = "") -> str:
    return os.getenv(name) or default


TS_CHANNEL_ID = env("TS_CHANNEL_ID")
TS_API_KEY = env("TS_API_KEY")

BATCH_SIZE = 8000
REQUEST_TIMEOUT = 30
REQUEST_RETRIES = 3

TS_OVERLAP_SECONDS = int(
    env("TS_OVERLAP_SECONDS", "300")
)

FULL_RESYNC = (
    env("FULL_RESYNC").lower()
    in {"1", "true", "yes"}
)

R2_ACCOUNT_ID = env("R2_ACCOUNT_ID")
R2_ACCESS_KEY_ID = env("R2_ACCESS_KEY_ID")
R2_SECRET_ACCESS_KEY = env("R2_SECRET_ACCESS_KEY")

R2_BUCKET = env("R2_BUCKET", "esp32-mac-probe")
R2_PREFIX = env("R2_PREFIX").strip("/")

R2_ENDPOINT_URL = env(
    "R2_ENDPOINT_URL",
    f"https://{R2_ACCOUNT_ID}.eu.r2.cloudflarestorage.com",
)

DATASET = "scd41/data_log"


# ============================================================
# PARQUET SCHEMA
# Must match migrate_to_r2.py exactly
# ============================================================

HEADERS = [
    "timestamp",
    "co2",
    "temp",
    "hum",
    "pressure",
    "voc_index",
    "nox_index",
    "relay_on",
    "relay_state_age_s",
]

FLOAT_FIELDS = [
    "co2",
    "temp",
    "hum",
    "pressure",
    "relay_state_age_s",
]

INTEGER_FIELDS = [
    "voc_index",
    "nox_index",
]

SCHEMA = pa.schema([
    pa.field("timestamp", pa.timestamp("us", tz="UTC")),
    pa.field("co2", pa.float64()),
    pa.field("temp", pa.float64()),
    pa.field("hum", pa.float64()),
    pa.field("pressure", pa.float64()),
    pa.field("voc_index", pa.int64()),
    pa.field("nox_index", pa.int64()),
    pa.field("relay_on", pa.bool_()),
    pa.field("relay_state_age_s", pa.float64()),
])


# ============================================================
# GENERAL HELPERS
# ============================================================

def require_env(name: str, value: str | None) -> str:
    if value:
        return value
    raise RuntimeError(
        f"Missing required environment variable: {name}"
    )


def parse_timestamp(value) -> datetime:
    if isinstance(value, datetime):
        result = value
    else:
        value = str(value).strip()

        if value.endswith("Z"):
            value = value[:-1] + "+00:00"

        result = datetime.fromisoformat(value)

    if result.tzinfo is None:
        result = result.replace(tzinfo=timezone.utc)

    return result.astimezone(timezone.utc)


def format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def api_time(timestamp: str) -> str:
    return timestamp.removesuffix("Z")


def month_string(timestamp: datetime) -> str:
    return timestamp.strftime("%Y-%m")


def normalize_float(value):
    if value is None or value == "":
        return None

    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(
            f"Invalid floating-point value: {value!r}"
        )

    return result if math.isfinite(result) else None


def normalize_integer(value):
    if value is None or value == "":
        return None

    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(
            f"Invalid integer value: {value!r}"
        )

    if not math.isfinite(number) or not number.is_integer():
        raise ValueError(
            f"Invalid integer value: {value!r}"
        )

    return int(number)


def normalize_bool(value):
    if value is None or value == "":
        return None

    if isinstance(value, bool):
        return value

    value = str(value).strip().lower()

    if value in {"1", "true", "yes", "on"}:
        return True

    if value in {"0", "false", "no", "off"}:
        return False

    raise ValueError(
        f"Invalid boolean value: {value!r}"
    )


def normalize_row(row: dict) -> dict:
    result = {
        "timestamp": parse_timestamp(row["timestamp"]),
    }

    for field in FLOAT_FIELDS:
        result[field] = normalize_float(row.get(field))

    for field in INTEGER_FIELDS:
        result[field] = normalize_integer(row.get(field))

    result["relay_on"] = normalize_bool(
        row.get("relay_on")
    )

    return result


def row_key(row: dict) -> tuple:
    """
    Same deduplication logic as migrate_to_r2.py:
    timestamp + all payload fields.

    Different measurements with the same timestamp
    are retained if their payload differs.
    """

    return tuple(
        row[field]
        for field in HEADERS
    )


# ============================================================
# THINGSPEAK
# ============================================================

def get_api_url() -> str:
    channel_id = require_env(
        "TS_CHANNEL_ID",
        TS_CHANNEL_ID,
    )

    return (
        f"https://api.thingspeak.com/channels/"
        f"{channel_id}/feeds.json"
    )


def feed_to_row(feed: dict) -> dict:
    raw = {
        "timestamp": feed["created_at"],
        "co2": feed.get("field1"),
        "temp": feed.get("field2"),
        "hum": feed.get("field3"),
        "pressure": feed.get("field4"),
        "voc_index": feed.get("field5"),
        "nox_index": feed.get("field6"),
        "relay_on": feed.get("field7"),
        "relay_state_age_s": feed.get("field8"),
    }

    return normalize_row(raw)


def request_feeds(params: dict) -> tuple[dict, list[dict]]:
    params = {
        "api_key": require_env("TS_API_KEY", TS_API_KEY),
        **params,
    }

    last_error = None

    for attempt in range(1, REQUEST_RETRIES + 1):
        try:
            response = requests.get(
                get_api_url(),
                params=params,
                timeout=REQUEST_TIMEOUT,
            )

            if (
                response.status_code == 429
                or response.status_code >= 500
            ):
                raise requests.HTTPError(
                    f"HTTP {response.status_code}",
                    response=response,
                )

            response.raise_for_status()

            payload = response.json()

            if (
                not isinstance(payload, dict)
                or "feeds" not in payload
            ):
                raise RuntimeError(
                    "Unexpected ThingSpeak response: "
                    f"{str(payload)[:200]}"
                )

            return (
                payload.get("channel", {}),
                payload.get("feeds") or [],
            )

        except (requests.RequestException, ValueError) as exc:
            last_error = exc

            print(
                f"WARNING: ThingSpeak request failed "
                f"(attempt {attempt}): {exc}",
                flush=True,
            )

            if attempt < REQUEST_RETRIES:
                time.sleep(2 * attempt)

    raise RuntimeError(
        f"ThingSpeak request failed: {last_error}"
    )


def fetch_range(
    start_timestamp: str | None,
) -> tuple[dict, list[dict]]:
    """
    Download all entries from start_timestamp to now.

    ThingSpeak returns the newest `results` records.
    Therefore, when there are more than 8000 records,
    we page backwards using the oldest timestamp.
    """

    seen: set[int] = set()
    feeds_all = []
    channel_info = {}
    end = None
    batch_number = 0

    while True:
        params = {
            "results": BATCH_SIZE,
        }

        if start_timestamp:
            params["start"] = api_time(start_timestamp)

        if end:
            params["end"] = api_time(end)

        info, feeds = request_feeds(params)
        batch_number += 1

        if not channel_info:
            channel_info = info

        new_in_batch = 0

        for feed in feeds:
            entry_id = feed.get("entry_id")

            if entry_id is None:
                continue

            entry_id = int(entry_id)

            if entry_id in seen:
                continue

            seen.add(entry_id)
            feeds_all.append(feed)
            new_in_batch += 1

        if feeds:
            print(
                f"DEBUG: Batch {batch_number}: "
                f"{len(feeds)} rows, {new_in_batch} new, "
                f"oldest={feeds[0].get('created_at')}, "
                f"newest={feeds[-1].get('created_at')}",
                flush=True,
            )

        if len(feeds) < BATCH_SIZE:
            break

        if new_in_batch == 0:
            print(
                "WARNING: No progress while paging; "
                "stopping to avoid an infinite loop.",
                flush=True,
            )
            break

        end = feeds[0]["created_at"]
        time.sleep(0.5)

    feeds_all.sort(
        key=lambda feed: int(feed.get("entry_id", 0))
    )

    return channel_info, feeds_all


def report_gaps(
    feeds: list[dict],
    channel_info: dict,
) -> None:
    gaps = []
    previous = None

    for feed in feeds:
        current = feed.get("entry_id")

        if current is None:
            continue

        current = int(current)

        if (
            previous is not None
            and current != previous + 1
        ):
            gaps.append(
                (previous + 1, current - 1)
            )

        previous = current

    last_entry_id = channel_info.get("last_entry_id")

    if (
        last_entry_id is not None
        and feeds
        and int(feeds[-1]["entry_id"]) != int(last_entry_id)
    ):
        print(
            "WARNING: latest exported entry_id does not "
            "match channel last_entry_id "
            f"({feeds[-1].get('entry_id')} vs {last_entry_id})",
            flush=True,
        )

    if gaps:
        preview = ", ".join(
            f"{a}-{b}" for a, b in gaps[:5]
        )

        print(
            f"WARNING: entry_id gaps "
            f"(deleted or missing entries): {preview}",
            flush=True,
        )
    else:
        print(
            "DEBUG: entry_id sequence is continuous.",
            flush=True,
        )


# ============================================================
# CLOUDFLARE R2
# ============================================================

def make_s3_client():
    required = {
        "R2_ACCOUNT_ID": R2_ACCOUNT_ID,
        "R2_ACCESS_KEY_ID": R2_ACCESS_KEY_ID,
        "R2_SECRET_ACCESS_KEY": R2_SECRET_ACCESS_KEY,
    }

    missing = [
        name
        for name, value in required.items()
        if not value
    ]

    if missing:
        raise RuntimeError(
            "Missing R2 environment variables: "
            + ", ".join(missing)
        )

    return boto3.client(
        "s3",
        endpoint_url=R2_ENDPOINT_URL,
        aws_access_key_id=R2_ACCESS_KEY_ID,
        aws_secret_access_key=R2_SECRET_ACCESS_KEY,
        region_name="auto",
    )


def object_key(month: str) -> str:
    year, month_number = month.split("-")

    key = (
        f"{DATASET}/"
        f"year={year}/"
        f"month={month_number}/"
        f"part-000.parquet"
    )

    if R2_PREFIX:
        key = f"{R2_PREFIX}/{key}"

    return key


def list_archive_objects(s3) -> list:
    prefix = f"{DATASET}/"

    if R2_PREFIX:
        prefix = f"{R2_PREFIX}/{prefix}"

    paginator = s3.get_paginator("list_objects_v2")

    objects = []

    for page in paginator.paginate(
        Bucket=R2_BUCKET,
        Prefix=prefix,
    ):
        for item in page.get("Contents", []):
            key = item["Key"]

            if (
                "/year=" in key
                and "/month=" in key
                and key.endswith(".parquet")
            ):
                objects.append(item)

    return sorted(
        objects,
        key=lambda item: item["Key"],
    )


def download_object(s3, key: str) -> bytes:
    response = s3.get_object(
        Bucket=R2_BUCKET,
        Key=key,
    )

    return response["Body"].read()


def read_parquet_rows(data: bytes, key: str) -> list:
    table = pq.read_table(
        io.BytesIO(data)
    )

    if table.column_names != HEADERS:
        raise RuntimeError(
            f"Unexpected columns in {key}: "
            f"{table.column_names}"
        )

    try:
        table = table.cast(SCHEMA, safe=True)
    except Exception as exc:
        raise RuntimeError(
            f"Unexpected Parquet schema in {key}: {exc}"
        ) from exc

    return [
        normalize_row(row)
        for row in table.to_pylist()
    ]


def read_month(s3, month: str) -> list:
    key = object_key(month)

    try:
        data = download_object(s3, key)

    except ClientError as exc:
        error = exc.response.get("Error", {})
        code = error.get("Code", "")

        if code in {"NoSuchKey", "404", "NotFound"}:
            return []

        raise RuntimeError(
            f"Cannot download R2 object {key}: {exc}"
        ) from exc

    except Exception as exc:
        raise RuntimeError(
            f"Cannot download R2 object {key}: {exc}"
        ) from exc

    rows = read_parquet_rows(data, key)

    for row in rows:
        actual_month = month_string(row["timestamp"])

        if actual_month != month:
            raise RuntimeError(
                f"Wrong month in {key}: "
                f"expected {month}, got {actual_month}"
            )

    return rows


def get_latest_timestamp(s3):
    objects = list_archive_objects(s3)

    if not objects:
        return None

    latest_object = objects[-1]
    key = latest_object["Key"]

    data = download_object(s3, key)
    rows = read_parquet_rows(data, key)

    if not rows:
        return None

    return max(
        row["timestamp"]
        for row in rows
    )


# ============================================================
# MERGE AND UPLOAD
# ============================================================

def table_from_rows(rows: list) -> pa.Table:
    return pa.Table.from_pylist(
        rows,
        schema=SCHEMA,
    )


def upload_parquet(
    s3,
    key: str,
    table: pa.Table,
) -> None:
    buffer = io.BytesIO()

    pq.write_table(
        table,
        buffer,
        compression="zstd",
        compression_level=6,
        use_dictionary=True,
        write_statistics=True,
    )

    data = buffer.getvalue()

    sha256 = hashlib.sha256(data).hexdigest()

    print(
        f"Uploading {key}: "
        f"{len(table):,} rows, "
        f"{len(data):,} bytes",
        flush=True,
    )

    s3.put_object(
        Bucket=R2_BUCKET,
        Key=key,
        Body=data,
        ContentType="application/vnd.apache.parquet",
        Metadata={
            "sha256": sha256,
        },
    )

    # Download the object and verify the actual uploaded bytes.
    downloaded = download_object(s3, key)

    downloaded_sha256 = hashlib.sha256(
        downloaded
    ).hexdigest()

    if downloaded_sha256 != sha256:
        raise RuntimeError(
            f"SHA256 verification failed: {key}"
        )

    if len(downloaded) != len(data):
        raise RuntimeError(
            f"Size verification failed: {key}"
        )

    # Also verify that the uploaded Parquet can be read.
    check = pq.read_table(
        io.BytesIO(downloaded)
    )

    if check.num_rows != table.num_rows:
        raise RuntimeError(
            f"Parquet row count verification failed: {key}"
        )

    if check.column_names != HEADERS:
        raise RuntimeError(
            f"Parquet schema verification failed: {key}"
        )

    print(
        f"Verified {key}: SHA256 and Parquet OK",
        flush=True,
    )


def merge_and_upload(s3, incoming_rows: list):
    by_month = defaultdict(list)

    for row in incoming_rows:
        month = month_string(row["timestamp"])
        by_month[month].append(row)

    for month in sorted(by_month):
        incoming = by_month[month]

        print(
            f"\nProcessing {month}: "
            f"{len(incoming):,} incoming rows",
            flush=True,
        )

        existing = read_month(
            s3,
            month,
        )

        existing_map = {}

        for row in existing:
            key = row_key(row)

            if key in existing_map:
                raise RuntimeError(
                    f"Duplicate row already exists in "
                    f"R2 archive for {month}. "
                    "Refusing to overwrite the partition."
                )

            existing_map[key] = row

        incoming_map = {}

        for row in incoming:
            incoming_map[row_key(row)] = row

        added = 0

        for key, row in incoming_map.items():
            if key not in existing_map:
                existing_map[key] = row
                added += 1

        merged = sorted(
            existing_map.values(),
            key=lambda row: row["timestamp"],
        )

        print(
            f"Existing: {len(existing):,}; "
            f"incoming unique: {len(incoming_map):,}; "
            f"added: {added:,}; "
            f"final: {len(merged):,}",
            flush=True,
        )

        if added == 0:
            print(
                "No new records. Skipping upload.",
                flush=True,
            )
            continue

        table = table_from_rows(merged)

        upload_parquet(
            s3,
            object_key(month),
            table,
        )


# ============================================================
# SYNC
# ============================================================

def sync():
    print("=" * 60)
    print("ThingSpeak -> Cloudflare R2 Parquet sync")
    print("=" * 60)

    print(f"Channel: {TS_CHANNEL_ID}")
    print(f"R2 bucket: {R2_BUCKET}")
    print(f"Dataset: {DATASET}")
    print(f"Overlap: {TS_OVERLAP_SECONDS} seconds")
    print(f"Full resync: {FULL_RESYNC}")

    s3 = make_s3_client()

    # Check R2 access before downloading from ThingSpeak.
    s3.list_objects_v2(
        Bucket=R2_BUCKET,
        MaxKeys=1,
    )

    print(
        "\nR2 connection successful.",
        flush=True,
    )

    latest = get_latest_timestamp(s3)

    if FULL_RESYNC:
        start_timestamp = None

        print(
            "FULL RESYNC enabled: "
            "downloading all available ThingSpeak data.",
            flush=True,
        )

    elif latest is None:
        start_timestamp = None

        print(
            "No existing archive found. "
            "Starting initial full sync.",
            flush=True,
        )

    else:
        start_timestamp = format_timestamp(
            latest - timedelta(
                seconds=TS_OVERLAP_SECONDS
            )
        )

        print(
            f"Latest archived timestamp: "
            f"{latest.isoformat()}",
            flush=True,
        )

        print(
            f"Incremental sync from: {start_timestamp}",
            flush=True,
        )

    channel_info, feeds = fetch_range(
        start_timestamp
    )

    if not feeds:
        if FULL_RESYNC or latest is None:
            raise RuntimeError(
                "No data downloaded from ThingSpeak. "
                "The archive was not modified. "
                "Check TS_CHANNEL_ID and TS_API_KEY."
            )

        print(
            "No new ThingSpeak records.",
            flush=True,
        )
        return

    report_gaps(
        feeds,
        channel_info,
    )

    rows = [
        feed_to_row(feed)
        for feed in feeds
    ]

    print(
        f"\nDownloaded {len(rows):,} records.",
        flush=True,
    )

    merge_and_upload(
        s3,
        rows,
    )

    print(
        "\nThingSpeak synchronization completed successfully.",
        flush=True,
    )


if __name__ == "__main__":
    import sys
    import traceback

    exit_code = 0

    try:
        sync()
    except BaseException:
        traceback.print_exc()
        exit_code = 1
    finally:
        sys.stdout.flush()
        sys.stderr.flush()
        # Skip C++ static destructors: pyarrow 26 aborts at interpreter shutdown
        # ("terminate called without an active exception").
        os._exit(exit_code)
