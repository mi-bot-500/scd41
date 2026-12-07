#!/usr/bin/env python3

import csv
import hashlib
import io
import math
import os
import urllib.error
import urllib.parse
import urllib.request

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from botocore.exceptions import ClientError


# ============================================================
# CONFIGURATION
# ============================================================

def env(name: str, default: str = "") -> str:
    return os.getenv(name) or default


INFLUX_URL = env(
    "INFLUX_URL",
    "https://eu-central-1-1.aws.cloud2.influxdata.com",
).rstrip("/")

INFLUX_TOKEN = env("INFLUX_TOKEN")
INFLUX_ORG = env("INFLUX_ORG", "ESP32")
INFLUX_MEASUREMENT = env(
    "INFLUX_MEASUREMENT",
    "internet_probe_raw",
)

INFLUX_OVERLAP_HOURS = int(
    env("INFLUX_OVERLAP_HOURS", "48")
)

INFLUX_TIMEOUT = int(
    env("INFLUX_TIMEOUT", "300")
)

INFLUX_FULL_RESYNC = (
    env("INFLUX_FULL_RESYNC", "false").lower()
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


BUCKETS = [
    "internet_quality",
    "internet_quality_mac",
]


# ============================================================
# DATA SCHEMA
# Must remain compatible with migrate_to_r2.py
# ============================================================

HEADERS = [
    "timestamp",
    "device",
    "dns_target",
    "icmp_target",
    "service_host",
    "dns_ms",
    "error_code",
    "icmp_jitter_ms",
    "icmp_loss_pct",
    "icmp_rtt_ms",
    "probe_success",
    "tcp_connect_ms",
]

DIMENSION_FIELDS = [
    "device",
    "dns_target",
    "icmp_target",
    "service_host",
]

NUMERIC_FIELDS = [
    "dns_ms",
    "icmp_jitter_ms",
    "icmp_loss_pct",
    "icmp_rtt_ms",
    "tcp_connect_ms",
]

SCHEMA = pa.schema([
    pa.field("timestamp", pa.timestamp("us", tz="UTC")),
    pa.field("device", pa.string()),
    pa.field("dns_target", pa.string()),
    pa.field("icmp_target", pa.string()),
    pa.field("service_host", pa.string()),
    pa.field("dns_ms", pa.float64()),
    pa.field("error_code", pa.string()),
    pa.field("icmp_jitter_ms", pa.float64()),
    pa.field("icmp_loss_pct", pa.float64()),
    pa.field("icmp_rtt_ms", pa.float64()),
    pa.field("probe_success", pa.bool_()),
    pa.field("tcp_connect_ms", pa.float64()),
])


# ============================================================
# GENERAL HELPERS
# ============================================================

def utc_now() -> datetime:
    return datetime.now(timezone.utc)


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


def month_string(timestamp: datetime) -> str:
    return timestamp.strftime("%Y-%m")


def month_from_key(key: str):
    import re

    match = re.search(
        r"year=(\d{4})/month=(\d{2})/",
        key,
    )

    if not match:
        return None

    return f"{match.group(1)}-{match.group(2)}"


def normalize_number(value):
    if value is None or value == "":
        return None

    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"Invalid numeric value: {value!r}")

    return result if math.isfinite(result) else None


def normalize_bool(value):
    if value is None or value == "":
        return None

    if isinstance(value, bool):
        return value

    value = str(value).strip().lower()

    if value in {"1", "true", "yes"}:
        return True

    if value in {"0", "false", "no"}:
        return False

    raise ValueError(f"Invalid boolean value: {value!r}")


def normalize_row(row: dict) -> dict:
    timestamp = parse_timestamp(
        row.get("timestamp") or row.get("_time")
    )

    result = {
        "timestamp": timestamp,
    }

    for field in DIMENSION_FIELDS:
        value = row.get(field)

        result[field] = (
            None if value is None or value == ""
            else str(value)
        )

    for field in NUMERIC_FIELDS:
        result[field] = normalize_number(row.get(field))

    error_code = row.get("error_code")

    result["error_code"] = (
        None if error_code is None or error_code == ""
        else str(error_code)
    )

    result["probe_success"] = normalize_bool(
        row.get("probe_success")
    )

    return result


def row_key(row: dict) -> tuple:
    """
    Deduplication key.

    Timestamp precision is preserved to microseconds.
    """

    return (
        row["timestamp"],
        row.get("device"),
        row.get("dns_target"),
        row.get("icmp_target"),
        row.get("service_host"),
    )


# ============================================================
# INFLUXDB
# ============================================================

def build_flux_query(bucket: str, start: datetime) -> str:
    start_text = start.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    fields = [
        "dns_ms",
        "error_code",
        "icmp_jitter_ms",
        "icmp_loss_pct",
        "icmp_rtt_ms",
        "probe_success",
        "tcp_connect_ms",
    ]

    field_list = ", ".join(
        f'"{field}"' for field in fields
    )

    return f'''
from(bucket: "{bucket}")
    |> range(start: time(v: "{start_text}"))
    |> filter(fn: (r) => r["_measurement"] == "{INFLUX_MEASUREMENT}")
    |> filter(fn: (r) => contains(value: r["_field"], set: [{field_list}]))
    |> pivot(
        rowKey: ["_time", "device", "dns_target", "icmp_target", "service_host"],
        columnKey: ["_field"],
        valueColumn: "_value"
    )
    |> map(fn: (r) => ({{
        r with
        dns_target: if exists r.dns_target and r.dns_target != ""
            then r.dns_target
            else r.service_host
    }}))
    |> keep(columns: [
        "_time",
        "_measurement",
        "device",
        "dns_target",
        "icmp_target",
        "service_host",
        "dns_ms",
        "error_code",
        "icmp_jitter_ms",
        "icmp_loss_pct",
        "icmp_rtt_ms",
        "probe_success",
        "tcp_connect_ms"
    ])
    |> group()
    |> sort(columns: ["_time"])
'''


def parse_influx_csv(content: str) -> list:
    """
    Parse InfluxDB annotated CSV.

    Handles:
    - annotation rows (#datatype, #group, #default)
    - repeated headers
    - multiple tables
    """

    result = []
    header = None

    reader = csv.reader(io.StringIO(content))

    for values in reader:
        if not values:
            continue

        if values[0].startswith("#"):
            continue

        if "_time" in values and "_measurement" in values:
            header = values
            continue

        if header is None:
            continue

        if len(values) != len(header):
            continue

        raw = dict(zip(header, values))

        if not raw.get("_time"):
            continue

        if raw.get("_measurement") != INFLUX_MEASUREMENT:
            continue

        row = {
            "timestamp": raw.get("_time"),
        }

        for field in DIMENSION_FIELDS:
            row[field] = raw.get(field) or None

        for field in NUMERIC_FIELDS:
            row[field] = raw.get(field) or None

        row["error_code"] = raw.get("error_code") or None
        row["probe_success"] = raw.get("probe_success") or None

        result.append(normalize_row(row))

    return result


def query_influx(bucket: str, start: datetime) -> list:
    if not INFLUX_TOKEN:
        raise RuntimeError("INFLUX_TOKEN is not configured")

    query = build_flux_query(bucket, start)

    url = (
        f"{INFLUX_URL}/api/v2/query?"
        + urllib.parse.urlencode({"org": INFLUX_ORG})
    )

    request = urllib.request.Request(
        url,
        data=query.encode("utf-8"),
        headers={
            "Authorization": f"Token {INFLUX_TOKEN}",
            "Content-Type": "application/vnd.flux",
            "Accept": "application/csv",
        },
        method="POST",
    )

    print(
        f"Querying InfluxDB bucket={bucket}, "
        f"from={start.isoformat()}",
        flush=True,
    )

    try:
        with urllib.request.urlopen(
            request,
            timeout=INFLUX_TIMEOUT,
        ) as response:
            content = response.read().decode("utf-8-sig")

    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"InfluxDB HTTP {exc.code}: {body[:2000]}"
        ) from exc

    except Exception as exc:
        raise RuntimeError(
            f"InfluxDB request failed: {exc}"
        ) from exc

    if content.lstrip().startswith('{"'):
        raise RuntimeError(
            f"InfluxDB returned an error: {content[:2000]}"
        )

    rows = parse_influx_csv(content)

    print(
        f"InfluxDB returned {len(rows):,} rows "
        f"for {bucket}",
        flush=True,
    )

    return rows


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
        name for name, value in required.items()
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


def object_key(dataset: str, month: str) -> str:
    year, month_number = month.split("-")

    key = (
        f"{dataset}/"
        f"year={year}/"
        f"month={month_number}/"
        f"part-000.parquet"
    )

    if R2_PREFIX:
        key = f"{R2_PREFIX}/{key}"

    return key


def list_archive_objects(s3, dataset: str) -> list:
    prefix = f"{dataset}/"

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


def upload_parquet(s3, key: str, table: pa.Table):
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

    # Verify by downloading the uploaded object.
    downloaded = download_object(s3, key)

    downloaded_sha256 = hashlib.sha256(
        downloaded
    ).hexdigest()

    if downloaded_sha256 != sha256:
        raise RuntimeError(
            f"SHA256 verification failed for {key}"
        )

    if len(downloaded) != len(data):
        raise RuntimeError(
            f"Size verification failed for {key}"
        )

    print(
        f"Verified {key}: SHA256 OK",
        flush=True,
    )


# ============================================================
# PARQUET READING
# ============================================================

def read_parquet_rows(data: bytes, key: str) -> list:
    table = pq.read_table(
        io.BytesIO(data)
    )

    if table.column_names != HEADERS:
        raise RuntimeError(
            f"Unexpected columns in {key}: "
            f"{table.column_names}"
        )

    rows = table.to_pylist()

    return [
        normalize_row(row)
        for row in rows
    ]


def read_month(s3, dataset: str, month: str) -> list:
    key = object_key(dataset, month)

    try:
        data = download_object(s3, key)

    except ClientError as exc:
        error_code = (
            exc.response
            .get("Error", {})
            .get("Code", "")
        )

        if error_code in {
            "NoSuchKey",
            "404",
            "NotFound",
        }:
            return []

        raise RuntimeError(
            f"Cannot download existing R2 object "
            f"{key}: {exc}"
        ) from exc

    except Exception as exc:
        raise RuntimeError(
            f"Cannot download existing R2 object "
            f"{key}: {exc}"
        ) from exc

    rows = read_parquet_rows(data, key)

    # Verify that the object contains only the expected month.
    for row in rows:
        actual_month = month_string(row["timestamp"])

        if actual_month != month:
            raise RuntimeError(
                f"Wrong month in {key}: "
                f"expected {month}, got {actual_month}"
            )

    return rows


# ============================================================
# MERGE AND DEDUPLICATION
# ============================================================

def row_content(row: dict) -> tuple:
    """
    Used to detect whether an existing row actually changed.
    """

    return (
        row["timestamp"],
        row.get("device"),
        row.get("dns_target"),
        row.get("icmp_target"),
        row.get("service_host"),
        row.get("dns_ms"),
        row.get("error_code"),
        row.get("icmp_jitter_ms"),
        row.get("icmp_loss_pct"),
        row.get("icmp_rtt_ms"),
        row.get("probe_success"),
        row.get("tcp_connect_ms"),
    )


def merge_month(
    existing_rows: list,
    incoming_rows: list,
) -> tuple:
    """
    Existing rows are retained.
    Incoming Influx rows replace existing rows with the same key.
    """

    merged = {
        row_key(row): row
        for row in existing_rows
    }

    old_count = len(merged)
    updated = 0

    for row in incoming_rows:
        key = row_key(row)

        previous = merged.get(key)

        if previous is None:
            merged[key] = row
            updated += 1

        elif row_content(previous) != row_content(row):
            merged[key] = row
            updated += 1

    result = sorted(
        merged.values(),
        key=lambda row: row["timestamp"],
    )

    return result, updated, len(merged) - old_count


def table_from_rows(rows: list) -> pa.Table:
    return pa.Table.from_pylist(
        rows,
        schema=SCHEMA,
    )


def merge_and_upload(
    s3,
    dataset: str,
    incoming_rows: list,
):
    by_month = defaultdict(list)

    for row in incoming_rows:
        month = month_string(row["timestamp"])
        by_month[month].append(row)

    if not by_month:
        print(
            f"No new data for {dataset}",
            flush=True,
        )
        return

    for month in sorted(by_month):
        new_rows = by_month[month]

        print(
            f"\n{dataset} / {month}: "
            f"{len(new_rows):,} incoming rows",
            flush=True,
        )

        existing_rows = read_month(
            s3,
            dataset,
            month,
        )

        merged_rows, updated, added = merge_month(
            existing_rows,
            new_rows,
        )

        print(
            f"Existing: {len(existing_rows):,}; "
            f"added: {added:,}; "
            f"updated: {updated:,}; "
            f"final: {len(merged_rows):,}",
            flush=True,
        )

        if updated == 0:
            print(
                "No changes. Skipping upload.",
                flush=True,
            )
            continue

        table = table_from_rows(merged_rows)

        key = object_key(dataset, month)

        upload_parquet(
            s3,
            key,
            table,
        )


# ============================================================
# INCREMENTAL SYNC
# ============================================================

def get_latest_timestamp(
    s3,
    dataset: str,
):
    objects = list_archive_objects(
        s3,
        dataset,
    )

    if not objects:
        return None

    latest_object = objects[-1]
    key = latest_object["Key"]

    data = download_object(s3, key)

    table = pq.read_table(
        io.BytesIO(data),
        columns=["timestamp"],
    )

    if table.num_rows == 0:
        return None

    timestamps = table.column(
        "timestamp"
    ).to_pylist()

    return max(timestamps)


def sync_bucket(s3, bucket: str):
    print("\n" + "=" * 60)
    print(f"SYNC: {bucket}")
    print("=" * 60)

    latest = get_latest_timestamp(
        s3,
        bucket,
    )

    if INFLUX_FULL_RESYNC:
        start = datetime(
            1970, 1, 1,
            tzinfo=timezone.utc,
        )

        print(
            "FULL RESYNC enabled: "
            "querying all available InfluxDB data",
            flush=True,
        )

    elif latest is None:
        start = datetime(
            1970, 1, 1,
            tzinfo=timezone.utc,
        )

        print(
            "No existing archive found. "
            "Starting full initial sync.",
            flush=True,
        )

    else:
        start = latest - timedelta(
            hours=INFLUX_OVERLAP_HOURS
        )

        print(
            f"Latest archived timestamp: "
            f"{latest.isoformat()}",
            flush=True,
        )

        print(
            f"Incremental sync with "
            f"{INFLUX_OVERLAP_HOURS}-hour overlap",
            flush=True,
        )

    incoming_rows = query_influx(
        bucket,
        start,
    )

    if not incoming_rows:
        print(
            f"No data returned for {bucket}",
            flush=True,
        )
        return

    merge_and_upload(
        s3,
        bucket,
        incoming_rows,
    )


# ============================================================
# MAIN
# ============================================================

def main():
    print("=" * 60)
    print("InfluxDB -> Cloudflare R2 Parquet sync")
    print("=" * 60)

    print(f"R2 bucket: {R2_BUCKET}")
    print(f"Influx org: {INFLUX_ORG}")
    print(f"Measurement: {INFLUX_MEASUREMENT}")
    print(f"Overlap: {INFLUX_OVERLAP_HOURS} hours")
    print(f"Full resync: {INFLUX_FULL_RESYNC}")

    s3 = make_s3_client()

    # Check R2 access before starting.
    s3.list_objects_v2(
        Bucket=R2_BUCKET,
        MaxKeys=1,
    )

    print(
        "\nR2 connection successful.",
        flush=True,
    )

    errors = []

    for bucket in BUCKETS:
        try:
            sync_bucket(
                s3,
                bucket,
            )

        except Exception as exc:
            print(
                f"\nERROR syncing {bucket}: {exc}",
                flush=True,
            )

            errors.append(
                (bucket, str(exc))
            )

    print("\n" + "=" * 60)
    print("SYNC SUMMARY")
    print("=" * 60)

    if errors:
        for bucket, error in errors:
            print(f"FAILED: {bucket}: {error}")

        raise RuntimeError(
            f"{len(errors)} bucket(s) failed"
        )

    print("All buckets synchronized successfully.")


if __name__ == "__main__":
    import sys
    import traceback

    exit_code = 0

    try:
        main()
    except BaseException:
        traceback.print_exc()
        exit_code = 1
    finally:
        sys.stdout.flush()
        sys.stderr.flush()
        # Skip C++ static destructors: pyarrow 26 aborts at interpreter shutdown
        # ("terminate called without an active exception").
        os._exit(exit_code)
    