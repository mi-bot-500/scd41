import csv
import os
import shutil
import tempfile
import time
from datetime import datetime, timedelta, timezone

import requests


def env(name: str, default: str = "") -> str:
    # GitHub Actions passes "" for missing secrets/vars; treat that as unset.
    return os.getenv(name) or default


TS_CHANNEL_ID = env("TS_CHANNEL_ID")
TS_API_KEY = env("TS_API_KEY")
CSV_FILE = env("CSV_FILE", "data_log.csv")
BATCH_SIZE = 8000  # ThingSpeak maximum per request
REQUEST_TIMEOUT = 30
REQUEST_RETRIES = 3
TS_OVERLAP_SECONDS = int(env("TS_OVERLAP_SECONDS", "300"))
FULL_RESYNC = env("FULL_RESYNC").lower() in {"1", "true", "yes"}

CSV_HEADERS = [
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
LEGACY_HEADERS = ["timestamp", "co2", "temp", "hum"]
PREVIOUS_HEADERS = [
    "timestamp",
    "co2",
    "temp",
    "hum",
    "pressure",
    "voc_index",
    "nox_index",
]
KNOWN_HEADERS = [CSV_HEADERS, PREVIOUS_HEADERS, LEGACY_HEADERS]

Row = list[str]


# ---------------------------------------------------------------- helpers

def require_env(name: str, value: str | None) -> str:
    if value:
        return value
    raise RuntimeError(f"Missing required environment variable: {name}")


def get_api_url() -> str:
    channel_id = require_env("TS_CHANNEL_ID", TS_CHANNEL_ID)
    return f"https://api.thingspeak.com/channels/{channel_id}/feeds.json"


def normalize_cell(value: object) -> str:
    return "" if value is None else str(value)


def normalize_ts(value: str) -> str:
    value = value.strip()
    return value if value.endswith("Z") else value + "Z"


def parse_timestamp(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    return datetime.fromisoformat(normalized).astimezone(timezone.utc)


def format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def api_time(timestamp: str) -> str:
    return timestamp.removesuffix("Z")


def feed_to_row(feed: dict) -> Row:
    return [normalize_ts(feed["created_at"])] + [
        normalize_cell(feed.get(f"field{i}")) for i in range(1, 9)
    ]


def detect_line_ending(path: str) -> str:
    """Keep the file's existing line ending, so appends don't mix styles."""
    try:
        with open(path, "rb") as f:
            first = f.readline()
        return "\r\n" if first.endswith(b"\r\n") else "\n"
    except OSError:
        return "\n"


# ------------------------------------------------------- reading archive

def inspect_csv_state() -> str:
    if not os.path.exists(CSV_FILE):
        return "missing"
    if os.stat(CSV_FILE).st_size == 0:
        return "empty"

    with open(CSV_FILE, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)

        if header is None:
            return "empty"
        if header in (LEGACY_HEADERS, PREVIOUS_HEADERS):
            return "legacy"
        if header != CSV_HEADERS:
            return "unknown_header"

        for row in reader:
            if row and row[0]:
                return "current"

    return "header_only"


def load_existing_rows() -> list[Row]:
    """Read the archive in any known header layout, mapped to CSV_HEADERS."""
    if not os.path.exists(CSV_FILE) or os.stat(CSV_FILE).st_size == 0:
        return []

    rows = []
    with open(CSV_FILE, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header not in KNOWN_HEADERS:
            return []

        for record in reader:
            if not record or not record[0]:
                continue
            values = dict(zip(header, record))
            values["timestamp"] = normalize_ts(values["timestamp"])
            rows.append([values.get(column, "") for column in CSV_HEADERS])

    return rows


def get_last_timestamp() -> str | None:
    last = None
    with open(CSV_FILE, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if row and row[0] and "T" in row[0]:
                timestamp = normalize_ts(row[0])
                if last is None or timestamp > last:
                    last = timestamp
    return last


def load_recent_signatures(start_timestamp: str) -> set[tuple[str, ...]]:
    signatures = set()
    with open(CSV_FILE, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if not row or not row[0]:
                continue
            row = [normalize_ts(row[0])] + row[1:]
            if row[0] >= start_timestamp:
                signatures.add(tuple(row))
    return signatures


# ------------------------------------------------------------ thingspeak

def request_feeds(params: dict) -> tuple[dict, list[dict]]:
    params = {"api_key": require_env("TS_API_KEY", TS_API_KEY), **params}
    last_error = None

    for attempt in range(1, REQUEST_RETRIES + 1):
        try:
            response = requests.get(get_api_url(), params=params, timeout=REQUEST_TIMEOUT)
            if response.status_code == 429 or response.status_code >= 500:
                raise requests.HTTPError(f"HTTP {response.status_code}", response=response)
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict) or "feeds" not in payload:
                # ThingSpeak answers "-1" for a bad key/channel.
                raise RuntimeError(f"Unexpected ThingSpeak response: {str(payload)[:200]}")
            return payload.get("channel", {}), payload.get("feeds") or []
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            print(f"WARNING: ThingSpeak request failed (attempt {attempt}): {exc}")
            time.sleep(2 * attempt)

    raise RuntimeError(f"ThingSpeak request failed: {last_error}")


def fetch_range(start_timestamp: str | None) -> tuple[dict, list[dict]]:
    """
    Fetch every entry from start_timestamp (or from the beginning) to now.

    ThingSpeak returns the NEWEST `results` entries of a range, so a backlog
    larger than 8000 must be paged backwards with `end`; a forward cursor
    would silently skip the older part.
    """
    seen: set[int] = set()
    feeds_all: list[dict] = []
    channel_info: dict = {}
    end = None

    while True:
        params = {"results": BATCH_SIZE}
        if start_timestamp:
            params["start"] = api_time(start_timestamp)
        if end:
            params["end"] = api_time(end)

        info, feeds = request_feeds(params)
        if not channel_info:
            channel_info = info  # from the first (newest) request

        new_in_batch = 0
        for feed in feeds:
            entry_id = feed.get("entry_id")
            if entry_id is None or entry_id in seen:
                continue
            seen.add(entry_id)
            feeds_all.append(feed)
            new_in_batch += 1

        if feeds:
            print(
                f"DEBUG: Batch {len(feeds)} rows, {new_in_batch} new, "
                f"oldest={feeds[0]['created_at']}, newest={feeds[-1]['created_at']}"
            )

        if len(feeds) < BATCH_SIZE:
            break
        if new_in_batch == 0:
            print("WARNING: No progress while paging; stopping to avoid a loop.")
            break

        end = feeds[0]["created_at"]  # `end` is inclusive; duplicates are skipped
        time.sleep(0.5)

    feeds_all.sort(key=lambda feed: feed.get("entry_id", 0))
    return channel_info, feeds_all


def report_gaps(feeds: list[dict], channel_info: dict) -> None:
    gaps = []
    previous = None
    for feed in feeds:
        current = feed.get("entry_id")
        if current is None:
            continue
        if previous is not None and current != previous + 1:
            gaps.append((previous + 1, current - 1))
        previous = current

    last_entry_id = channel_info.get("last_entry_id")
    if last_entry_id is not None and feeds and feeds[-1].get("entry_id") != last_entry_id:
        print(
            "WARNING: latest exported entry_id does not match channel "
            f"last_entry_id ({feeds[-1].get('entry_id')} vs {last_entry_id})."
        )

    if gaps:
        preview = ", ".join(f"{a}-{b}" for a, b in gaps[:5])
        print(f"WARNING: entry_id gaps (deleted or missing entries): {preview}")
    else:
        print("DEBUG: entry_id sequence is continuous.")


# ------------------------------------------------------------ writing

def write_rows_atomic(rows: list[Row], line_ending: str) -> None:
    directory = os.path.dirname(os.path.abspath(CSV_FILE))
    fd, temp_path = tempfile.mkstemp(prefix=".data_log_", suffix=".csv", dir=directory)
    os.close(fd)
    try:
        with open(temp_path, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, lineterminator=line_ending)
            writer.writerow(CSV_HEADERS)
            writer.writerows(rows)
        os.replace(temp_path, CSV_FILE)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


def append_rows_atomic(rows: list[Row]) -> None:
    line_ending = detect_line_ending(CSV_FILE)
    directory = os.path.dirname(os.path.abspath(CSV_FILE))
    fd, temp_path = tempfile.mkstemp(prefix=".data_log_", suffix=".csv", dir=directory)
    os.close(fd)
    try:
        shutil.copyfile(CSV_FILE, temp_path)
        with open(temp_path, "rb") as f:
            f.seek(-1, os.SEEK_END)
            needs_newline = f.read(1) not in (b"\n", b"\r")
        with open(temp_path, "a", encoding="utf-8", newline="") as f:
            if needs_newline:
                f.write(line_ending)
            csv.writer(f, lineterminator=line_ending).writerows(rows)
        os.replace(temp_path, CSV_FILE)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


# ------------------------------------------------------------ sync

def sync_full_history(state: str) -> None:
    print(f"DEBUG: Starting full sync into {CSV_FILE} (state={state})")

    if state == "unknown_header":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        backup = f"{os.path.splitext(CSV_FILE)[0]}.invalid-{stamp}.csv"
        shutil.copy2(CSV_FILE, backup)
        print(f"WARNING: Unexpected CSV header; old file kept as {backup}")
        existing = []
    else:
        existing = load_existing_rows()

    channel_info, feeds = fetch_range(None)
    if not feeds:
        raise RuntimeError(
            "No data downloaded from ThingSpeak; archive left unchanged. "
            "Verify TS_CHANNEL_ID and TS_API_KEY."
        )

    report_gaps(feeds, channel_info)

    # Non-destructive merge: ThingSpeak wins for timestamps it still has,
    # rows only present in the old archive (cleared/deleted data, legacy
    # layout) are kept.
    new_rows = [feed_to_row(feed) for feed in feeds]
    remote_timestamps = {row[0] for row in new_rows}
    kept = [row for row in existing if row[0] not in remote_timestamps]
    merged = sorted(kept + new_rows, key=lambda row: row[0])

    line_ending = detect_line_ending(CSV_FILE) if os.path.exists(CSV_FILE) else "\n"
    write_rows_atomic(merged, line_ending)
    print(
        f"DEBUG: Full sync wrote {len(merged)} rows to {CSV_FILE} "
        f"({len(new_rows)} from ThingSpeak, {len(kept)} kept from archive)"
    )


def sync_incremental() -> None:
    last_timestamp = get_last_timestamp()
    if last_timestamp is None:
        sync_full_history("header_only")
        return

    overlap_start = format_timestamp(
        parse_timestamp(last_timestamp) - timedelta(seconds=TS_OVERLAP_SECONDS)
    )
    print(f"DEBUG: Last timestamp {last_timestamp}, overlap_start={overlap_start}")

    seen = load_recent_signatures(overlap_start)
    channel_info, feeds = fetch_range(overlap_start)

    new_rows = []
    for feed in feeds:
        row = feed_to_row(feed)
        if row[0] < overlap_start:
            continue
        signature = tuple(row)
        if signature in seen:
            continue
        seen.add(signature)
        new_rows.append(row)

    if not new_rows:
        print("DEBUG: No new data.")
        return

    append_rows_atomic(new_rows)
    print(
        f"DEBUG: Incremental sync added {len(new_rows)} rows, "
        f"last={new_rows[-1][0]}, remote_last_entry_id={channel_info.get('last_entry_id')}"
    )


def sync() -> None:
    state = inspect_csv_state()

    if FULL_RESYNC:
        sync_full_history(state)
    elif state in {"missing", "empty", "header_only", "legacy", "unknown_header"}:
        sync_full_history(state)
    else:
        sync_incremental()


if __name__ == "__main__":
    sync()
