import csv
import io
import os
import re
import shutil
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path


def env(name: str, default: str = "") -> str:
    # GitHub Actions passes "" for missing secrets/vars; treat that as unset.
    return os.getenv(name) or default


INFLUX_URL = env("INFLUX_URL", "https://eu-central-1-1.aws.cloud2.influxdata.com")
INFLUX_TOKEN = env("INFLUX_TOKEN")
INFLUX_ORG = env("INFLUX_ORG", "ESP32")
INFLUX_MEASUREMENT = env("INFLUX_MEASUREMENT", "internet_probe_raw")
INFLUX_OVERLAP_HOURS = int(env("INFLUX_OVERLAP_HOURS", "48"))
INFLUX_TIMEOUT = int(env("INFLUX_TIMEOUT", "300"))
INFLUX_FULL_RESYNC = env("INFLUX_FULL_RESYNC").lower() in {"1", "true", "yes"}

# Compact, pre-filtered files for Grafana (Infinity datasource).
GRAFANA_FEED_DIR = env("GRAFANA_FEED_DIR", "grafana")
GRAFANA_FEED_DAYS = int(env("GRAFANA_FEED_DAYS", "90"))
GRAFANA_FEED_BUCKET_MINUTES = int(env("GRAFANA_FEED_BUCKET_MINUTES", "10"))

EXPORTS = [
    (
        env("INTERNET_QUALITY_BUCKET", "internet_quality"),
        env("INTERNET_QUALITY_CSV", "internet_quality.csv"),
    ),
    (
        env("INTERNET_QUALITY_MAC_BUCKET", "internet_quality_mac"),
        env("INTERNET_QUALITY_MAC_CSV", "internet_quality_mac.csv"),
    ),
]

CSV_HEADERS = [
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

Row = dict[str, str]
Key = tuple[str, str, str, str, str]


# ---------------------------------------------------------------- helpers

def require_env(name: str, value: str | None) -> str:
    if value:
        return value
    raise RuntimeError(f"Missing required environment variable: {name}")


def row_key(row: Row) -> Key:
    return (
        row.get("timestamp", ""),
        row.get("device", ""),
        row.get("dns_target", ""),
        row.get("icmp_target", ""),
        row.get("service_host", ""),
    )


def parse_timestamp(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(normalized)

    if parsed.tzinfo is None:
        raise ValueError(f"Timestamp has no timezone: {value}")

    return parsed.astimezone(timezone.utc)


def format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def month_of(timestamp: str) -> str:
    return parse_timestamp(timestamp).strftime("%Y-%m")


def monthly_path(base_path: str, month: str) -> str:
    path = Path(base_path)
    return str(path.with_name(f"{path.stem}_{month}{path.suffix}"))


def month_from_path(base_path: str, path: str) -> str:
    stem = Path(base_path).stem
    return Path(path).stem[len(stem) + 1:]


def get_monthly_files(base_path: str) -> list[str]:
    path = Path(base_path)
    pattern = f"{path.stem}_????-??{path.suffix}"
    files = []

    for candidate in path.parent.glob(pattern):
        match = re.fullmatch(
            re.escape(path.stem) + r"_(\d{4}-\d{2})" + re.escape(path.suffix),
            candidate.name,
        )
        if match:
            try:
                datetime.strptime(match.group(1), "%Y-%m")
            except ValueError:
                continue
            files.append(str(candidate))

    return sorted(files)


def new_writer(f) -> csv.DictWriter:
    return csv.DictWriter(f, fieldnames=CSV_HEADERS, lineterminator="\n")


def write_csv(path: str, rows: list[Row]) -> None:
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = new_writer(f)
        writer.writeheader()
        writer.writerows(rows)


def row_is_valid(row: dict, expected_month: str) -> bool:
    if None in row or any(value is None for value in row.values()):
        return False

    timestamp = row.get("timestamp", "")
    if not timestamp:
        return False

    try:
        return month_of(timestamp) == expected_month
    except ValueError:
        return False


# ------------------------------------------------------- reading archive

def inspect_csv(path: str, base_path: str) -> str:
    if not os.path.exists(path):
        return "missing"

    if os.stat(path).st_size == 0:
        return "invalid"

    expected_month = month_from_path(base_path, path)
    has_data = False

    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)

            if reader.fieldnames != CSV_HEADERS:
                print(f"WARNING: Unexpected CSV header in {path}")
                return "invalid"

            for row in reader:
                if not row_is_valid(row, expected_month):
                    print(f"WARNING: Bad row in {path} (line {reader.line_num})")
                    return "invalid"
                has_data = True

    except Exception as exc:
        print(f"WARNING: Cannot inspect {path}: {exc}")
        return "invalid"

    return "current" if has_data else "invalid"


def load_salvageable_rows(path: str, base_path: str) -> list[Row] | None:
    """Return valid rows of a monthly file, or None if the file is unreadable."""
    expected_month = month_from_path(base_path, path)

    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != CSV_HEADERS:
                return None
            return [row for row in reader if row_is_valid(row, expected_month)]
    except Exception as exc:
        print(f"WARNING: Cannot read {path}: {exc}")
        return None


def get_last_timestamp(base_path: str) -> str | None:
    # Files are validated to contain only rows of their own month,
    # so the latest timestamp is always in the newest non-empty file.
    for path in reversed(get_monthly_files(base_path)):
        last = None
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                timestamp = row.get("timestamp", "")
                if timestamp and (last is None or timestamp > last):
                    last = timestamp
        if last:
            return last
    return None


def load_recent_keys(base_path: str, start_timestamp: str) -> set[Key]:
    start_month = month_of(start_timestamp)
    seen_keys = set()

    for path in get_monthly_files(base_path):
        if month_from_path(base_path, path) < start_month:
            continue

        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                timestamp = row.get("timestamp", "")
                if timestamp and timestamp >= start_timestamp:
                    seen_keys.add(row_key(row))

    return seen_keys


# ------------------------------------------------------------ influx

def build_query(bucket: str, start_timestamp: str | None) -> str:
    range_start = f'time(v: "{start_timestamp}")' if start_timestamp else "0"

    return f"""from(bucket: "{bucket}")
  |> range(start: {range_start})
  |> filter(fn: (r) => r._measurement == "{INFLUX_MEASUREMENT}")
  |> map(fn: (r) => ({{ r with dns_target: if exists r.dns_target then r.dns_target else r.service_host }}))
  |> keep(columns: ["_time", "_field", "_value", "device", "dns_target", "icmp_target", "service_host"])
  |> pivot(rowKey:["_time", "device", "dns_target", "icmp_target", "service_host"], columnKey:["_field"], valueColumn:"_value")
  |> group(columns: [])
  |> sort(columns: ["_time"])"""


def run_query(bucket: str, start_timestamp: str | None) -> str:
    org = urllib.parse.quote(INFLUX_ORG, safe="")
    request = urllib.request.Request(
        f"{INFLUX_URL.rstrip('/')}/api/v2/query?org={org}",
        data=build_query(bucket, start_timestamp).encode("utf-8"),
        headers={
            "Authorization": f"Token {require_env('INFLUX_TOKEN', INFLUX_TOKEN)}",
            "Accept": "application/csv",
            "Content-Type": "application/vnd.flux",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=INFLUX_TIMEOUT) as response:
            return response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Influx query failed for {bucket}: HTTP {exc.code} {body}"
        ) from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Influx query failed for {bucket}: {exc}") from exc


def iter_influx_csv(payload: str, bucket: str):
    """
    Parse Influx CSV output. The response may contain several tables,
    each preceded by a blank line and its own header (columns can differ).
    Errors can arrive with HTTP 200 as a table with an "error" column.
    """
    header = None

    for record in csv.reader(io.StringIO(payload)):
        if not record or all(not cell for cell in record):
            header = None
            continue

        if record[0].startswith("#"):
            continue  # annotation rows, if any

        if header is None:
            header = record
            if "error" in header and "_time" not in header:
                raise RuntimeError(
                    f"Influx returned an error for {bucket}: {payload[:1000]}"
                )
            continue

        yield dict(zip(header, record))


def normalize_bool(value: str) -> str:
    lowered = value.lower()
    if lowered == "true":
        return "1"
    if lowered == "false":
        return "0"
    return value


def map_row(row: Row) -> Row | None:
    timestamp = row.get("_time")

    if not timestamp:
        return None

    return {
        "timestamp": format_timestamp(parse_timestamp(timestamp)),
        "device": row.get("device", ""),
        "dns_target": row.get("dns_target", "") or row.get("service_host", ""),
        "icmp_target": row.get("icmp_target", ""),
        "service_host": row.get("service_host", ""),
        "dns_ms": row.get("dns_ms", ""),
        "error_code": row.get("error_code", ""),
        "icmp_jitter_ms": row.get("icmp_jitter_ms", ""),
        "icmp_loss_pct": row.get("icmp_loss_pct", ""),
        "icmp_rtt_ms": row.get("icmp_rtt_ms", ""),
        "probe_success": normalize_bool(row.get("probe_success", "")),
        "tcp_connect_ms": row.get("tcp_connect_ms", ""),
    }


def fetch_rows(bucket: str, start_timestamp: str | None) -> list[Row]:
    payload = run_query(bucket, start_timestamp)
    rows = []

    for raw_row in iter_influx_csv(payload, bucket):
        mapped = map_row(raw_row)
        if mapped is not None:
            rows.append(mapped)

    return rows


def group_by_month(rows: list[Row]) -> dict[str, list[Row]]:
    grouped = defaultdict(list)

    for row in rows:
        grouped[month_of(row["timestamp"])].append(row)

    for month_rows in grouped.values():
        month_rows.sort(key=lambda row: row["timestamp"])

    return dict(grouped)


# ------------------------------------------------------------ writing

def write_full_archive(base_path: str, new_rows: list[Row]) -> int:
    """
    Non-destructive rebuild: rows already in the archive are kept and
    merged with rows from Influx (Influx wins on equal keys). Months that
    Influx no longer has (retention) are left untouched. Unreadable files
    are renamed to *.invalid.csv instead of being deleted.

    All files are prepared first, then installed; on failure the previous
    archive is restored.
    """
    base = Path(base_path)
    parent = base.parent
    parent.mkdir(parents=True, exist_ok=True)

    merged: dict[str, dict[Key, Row]] = defaultdict(dict)
    broken_files = []

    old_files = get_monthly_files(base_path)
    for path in old_files:
        rows = load_salvageable_rows(path, base_path)
        if rows is None:
            broken_files.append(path)
            continue
        month = month_from_path(base_path, path)
        for row in rows:
            merged[month][row_key(row)] = row

    for row in new_rows:
        merged[month_of(row["timestamp"])][row_key(row)] = row

    with tempfile.TemporaryDirectory(prefix=".influx_sync_", dir=str(parent)) as temp_dir:
        temp_root = Path(temp_dir)
        staged_dir = temp_root / "staged"
        backup_dir = temp_root / "backup"
        staged_dir.mkdir()
        backup_dir.mkdir()

        staged_files = []
        for month, rows_by_key in sorted(merged.items()):
            if not rows_by_key:
                continue
            final_path = Path(monthly_path(base_path, month))
            staged_path = staged_dir / final_path.name
            month_rows = sorted(rows_by_key.values(), key=lambda r: r["timestamp"])
            write_csv(str(staged_path), month_rows)
            staged_files.append((staged_path, final_path, len(month_rows)))

        moved_old = []
        installed_new = []

        try:
            for old_path in old_files:
                source = Path(old_path)
                backup_path = backup_dir / source.name
                os.replace(source, backup_path)
                moved_old.append((backup_path, source))

            for staged_path, final_path, _ in staged_files:
                os.replace(staged_path, final_path)
                installed_new.append(final_path)

            # Keep unreadable files for manual inspection, out of the glob.
            for broken in broken_files:
                source = backup_dir / Path(broken).name
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
                target = Path(broken).with_suffix(f".invalid-{stamp}{base.suffix}")
                shutil.copy2(source, target)
                print(f"WARNING: Unreadable file kept as {target}")

        except Exception:
            for path in installed_new:
                if path.exists():
                    path.unlink()
            for backup_path, original_path in reversed(moved_old):
                if backup_path.exists():
                    os.replace(backup_path, original_path)
            raise

    total = 0
    for _, final_path, count in staged_files:
        print(f"Wrote {count} rows to {final_path}")
        total += count

    return total


def append_monthly_rows(base_path: str, rows: list[Row]) -> int:
    """Append via temp copy + atomic replace, so a crash never leaves a torn file."""
    total = 0

    for month, month_rows in sorted(group_by_month(rows).items()):
        path = monthly_path(base_path, month)
        file_exists = os.path.exists(path) and os.path.getsize(path) > 0

        if file_exists and inspect_csv(path, base_path) != "current":
            raise RuntimeError(f"Refusing to append to invalid monthly file: {path}")

        directory = os.path.dirname(os.path.abspath(path))
        fd, temp_path = tempfile.mkstemp(prefix=".append_", suffix=".csv", dir=directory)
        os.close(fd)

        try:
            if file_exists:
                shutil.copyfile(path, temp_path)
                needs_newline = False
                with open(temp_path, "rb") as f:
                    f.seek(-1, os.SEEK_END)
                    needs_newline = f.read(1) not in (b"\n", b"\r")

            with open(temp_path, "a", encoding="utf-8", newline="") as f:
                if file_exists and needs_newline:
                    f.write("\n")
                writer = new_writer(f)
                if not file_exists:
                    writer.writeheader()
                writer.writerows(month_rows)

            os.replace(temp_path, path)
        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)

        print(f"Appended {len(month_rows)} rows to {path}")
        total += len(month_rows)

    return total


# ------------------------------------------------------- grafana feeds

METRIC_FIELDS = [
    "dns_ms",
    "icmp_jitter_ms",
    "icmp_loss_pct",
    "icmp_rtt_ms",
    "probe_success",
    "tcp_connect_ms",
]
FEED_HEADERS = ["timestamp", *METRIC_FIELDS, "error_code", "samples"]


def safe_name(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", value) or "_"


def format_number(value: float) -> str:
    text = f"{value:.3f}".rstrip("0").rstrip(".")
    return "0" if text == "-0" else text


def aggregate_error_codes(codes: list[str]) -> str:
    present = [code for code in codes if code != ""]
    errors = [code for code in present if code != "0"]
    if errors:
        # Most frequent non-zero code in the bucket.
        return max(set(errors), key=lambda code: (errors.count(code), code))
    return present[0] if present else ""


def aggregate_bucket(rows: list[Row]) -> Row:
    result = {"samples": str(len(rows))}

    for field in METRIC_FIELDS:
        values = []
        for row in rows:
            try:
                values.append(float(row.get(field, "")))
            except ValueError:
                continue
        result[field] = format_number(sum(values) / len(values)) if values else ""

    result["error_code"] = aggregate_error_codes([r.get("error_code", "") for r in rows])
    return result


def build_grafana_feeds(bucket: str, base_path: str) -> None:
    """
    Write small CSVs that Grafana reads directly from GitHub:

      grafana/<bucket>/<device>/icmp_<icmp_target>.csv
      grafana/<bucket>/<device>/svc_<service_host>.csv
      grafana/<bucket>/<device>/icmp_<icmp_target>__svc_<service_host>.csv

    Each file holds GRAFANA_FEED_BUCKET_MINUTES averages for the last
    GRAFANA_FEED_DAYS days, i.e. the same filtering + mean that the
    dashboard's Flux queries do. probe_success becomes a success ratio 0..1.
    """
    now = datetime.now(timezone.utc)
    window_start = format_timestamp(now - timedelta(days=GRAFANA_FEED_DAYS))
    start_month = month_of(window_start)
    step = GRAFANA_FEED_BUCKET_MINUTES * 60

    # (device, feed name) -> bucket start -> rows
    feeds: dict[tuple[str, str], dict[int, list[Row]]] = defaultdict(
        lambda: defaultdict(list)
    )

    for path in get_monthly_files(base_path):
        if month_from_path(base_path, path) < start_month:
            continue
        if inspect_csv(path, base_path) != "current":
            print(f"WARNING: Skipping invalid file for Grafana feed: {path}")
            continue

        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                timestamp = row["timestamp"]
                if timestamp < window_start:
                    continue

                epoch = int(parse_timestamp(timestamp).timestamp())
                slot = epoch - epoch % step
                device = row["device"]
                icmp = row["icmp_target"]
                svc = row["service_host"]

                names = []
                if icmp:
                    names.append(f"icmp_{safe_name(icmp)}")
                if svc:
                    names.append(f"svc_{safe_name(svc)}")
                if icmp and svc:
                    names.append(f"icmp_{safe_name(icmp)}__svc_{safe_name(svc)}")

                for name in names:
                    feeds[(device, name)][slot].append(row)

    target_dir = Path(base_path).parent / GRAFANA_FEED_DIR / safe_name(bucket)
    target_dir.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(
        prefix=".feed_", dir=str(target_dir.parent)
    ) as temp_dir:
        staged = Path(temp_dir) / "new"
        staged.mkdir()

        for (device, name), slots in feeds.items():
            device_dir = staged / safe_name(device or "unknown")
            device_dir.mkdir(exist_ok=True)

            with open(device_dir / f"{name}.csv", "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=FEED_HEADERS, lineterminator="\n")
                writer.writeheader()
                for slot in sorted(slots):
                    out = aggregate_bucket(slots[slot])
                    out["timestamp"] = format_timestamp(
                        datetime.fromtimestamp(slot, timezone.utc)
                    )
                    writer.writerow(out)

        # Swap the whole directory so stale feeds (removed targets) disappear.
        old = Path(temp_dir) / "old"
        if target_dir.exists():
            os.replace(target_dir, old)
        try:
            os.replace(staged, target_dir)
        except Exception:
            if old.exists():
                os.replace(old, target_dir)
            raise

    print(f"Grafana feeds: {len(feeds)} files in {target_dir} "
          f"(last {GRAFANA_FEED_DAYS} d, {GRAFANA_FEED_BUCKET_MINUTES} min)")


# ------------------------------------------------------------ sync

def full_rebuild(bucket: str, output_path: str, reason: str) -> None:
    print(f"Starting full export from {bucket} ({reason})")
    rows = fetch_rows(bucket, None)

    if not rows:
        print(
            f"WARNING: Influx returned 0 rows for {bucket}; "
            "archive left unchanged."
        )
        return

    total = write_full_archive(output_path, rows)
    print(f"Full export completed: {len(rows)} rows fetched from {bucket}, "
          f"{total} rows in archive")


def sync_bucket(bucket: str, output_path: str) -> None:
    monthly_files = get_monthly_files(output_path)
    invalid_files = [
        path for path in monthly_files
        if inspect_csv(path, output_path) != "current"
    ]

    if INFLUX_FULL_RESYNC:
        full_rebuild(bucket, output_path, "INFLUX_FULL_RESYNC is set")
        return
    if not monthly_files:
        full_rebuild(bucket, output_path, "no archive yet")
        return
    if invalid_files:
        full_rebuild(bucket, output_path, f"invalid files: {invalid_files}")
        return

    last_timestamp = get_last_timestamp(output_path)
    if last_timestamp is None:
        full_rebuild(bucket, output_path, "archive has no timestamps")
        return

    overlap_start = format_timestamp(
        parse_timestamp(last_timestamp) - timedelta(hours=INFLUX_OVERLAP_HOURS)
    )

    seen_keys = load_recent_keys(output_path, overlap_start)
    new_rows = []

    for row in fetch_rows(bucket, overlap_start):
        key = row_key(row)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        new_rows.append(row)

    if not new_rows:
        print(f"No new rows for {bucket}. Overlap start={overlap_start}")
        return

    total = append_monthly_rows(output_path, new_rows)
    print(
        f"Incremental export completed: {total} new rows from {bucket}. "
        f"Overlap start={overlap_start}"
    )


def sync() -> None:
    errors = []

    for bucket, output_path in EXPORTS:
        print(f"\n--- Syncing bucket: {bucket} ---")
        try:
            sync_bucket(bucket, output_path)
        except Exception as exc:
            # One failing bucket must not block the other.
            print(f"ERROR: {bucket}: {exc}")
            errors.append(bucket)

        # Rebuild feeds from whatever the archive holds, even if sync failed.
        try:
            build_grafana_feeds(bucket, output_path)
        except Exception as exc:
            print(f"ERROR: Grafana feeds for {bucket}: {exc}")
            errors.append(f"{bucket} (feeds)")

    if errors:
        raise SystemExit(f"Sync failed for: {', '.join(errors)}")


if __name__ == "__main__":
    sync()
