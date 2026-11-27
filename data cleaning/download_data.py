import csv
import gzip
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen

from huggingface_hub import HfApi, hf_hub_url

REPO_ID = "McAuley-Lab/Amazon-Reviews-2023"
CATEGORY = "All_Beauty"
NUM_ROWS = 5000
OUTPUT_PATH = Path("data") / "new_data.csv"
COLUMNS = ["id", "source", "item_id", "review", "rating", "date"]
REVIEW_PREFIX = "raw/review_categories/"
REQUEST_TIMEOUT = 60


def clean_text(value):
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value)).strip()


def build_review(record):
    title = clean_text(record.get("title"))
    text = clean_text(record.get("text"))
    if title and text:
        return f"{title}. {text}"
    return title or text


def parse_rating(value):
    try:
        rating = int(round(float(value)))
    except (TypeError, ValueError):
        return None
    return rating if 1 <= rating <= 5 else None


def parse_date(value):
    try:
        timestamp = float(value)
    except (TypeError, ValueError):
        return ""
    if timestamp > 1e11:
        timestamp /= 1000.0
    try:
        return datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime("%Y-%m-%d")
    except (OverflowError, OSError, ValueError):
        return ""


def parse_record(record):
    review = build_review(record)
    rating = parse_rating(record.get("rating"))
    if not review or rating is None:
        return None
    item_id = clean_text(record.get("parent_asin")) or clean_text(record.get("asin"))
    return {
        "item_id": item_id,
        "review": review,
        "rating": rating,
        "date": parse_date(record.get("timestamp")),
    }


def find_data_file(api, token):
    files = api.list_repo_files(REPO_ID, repo_type="dataset", token=token)
    candidates = {
        f: f for f in files
        if f.startswith(REVIEW_PREFIX) and f.endswith((".jsonl", ".jsonl.gz", ".parquet"))
    }
    for ext in (".jsonl", ".jsonl.gz"):
        path = f"{REVIEW_PREFIX}{CATEGORY}{ext}"
        if path in candidates:
            return path
    available = sorted(
        Path(f).name.split(".")[0] for f in candidates
    )
    raise SystemExit(
        f"Category '{CATEGORY}' not found in {REPO_ID}.\n"
        f"Available categories: {', '.join(available) or 'none found'}"
    )


def stream_lines(path, token):
    url = hf_hub_url(REPO_ID, filename=path, repo_type="dataset")
    headers = {"User-Agent": "download_data/1.0"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    response = urlopen(Request(url, headers=headers), timeout=REQUEST_TIMEOUT)
    stream = gzip.GzipFile(fileobj=response) if path.endswith(".gz") else response
    try:
        for raw in stream:
            line = raw.strip()
            if line:
                yield line
    finally:
        response.close()


def collect_rows(path, token, limit):
    rows = []
    seen = set()
    scanned = 0
    for line in stream_lines(path, token):
        scanned += 1
        try:
            record = json.loads(line)
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
        if not isinstance(record, dict):
            continue
        parsed = parse_record(record)
        if parsed is None:
            continue
        key = (parsed["item_id"], parsed["review"])
        if key in seen:
            continue
        seen.add(key)
        rows.append(parsed)
        if len(rows) >= limit:
            break
    return rows, scanned


def write_csv(rows, output_path):
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        for index, row in enumerate(rows):
            writer.writerow({
                "id": f"prod_{index}",
                "source": "product",
                "item_id": row["item_id"],
                "review": row["review"],
                "rating": row["rating"],
                "date": row["date"],
            })


def print_summary(rows, scanned, output_path):
    print(f"Output path : {output_path.resolve()}")
    print(f"Rows saved  : {len(rows)} (scanned {scanned} source lines)")
    print("Preview (first 3 rows):")
    for index, row in enumerate(rows[:3]):
        review = row["review"]
        if len(review) > 100:
            review = review[:100] + "..."
        print(
            f"  prod_{index} | product | {row['item_id']} | "
            f"{row['rating']} | {row['date']} | {review}"
        )


def main():
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    if NUM_ROWS <= 0:
        raise SystemExit("NUM_ROWS must be a positive integer.")

    token = os.environ.get("HF_TOKEN") or None
    api = HfApi()

    path = find_data_file(api, token)
    if path.endswith(".parquet"):
        raise SystemExit(f"Unsupported file format: {path}")
    print(f"Streaming {NUM_ROWS} rows from {REPO_ID}/{path} ...")

    rows, scanned = collect_rows(path, token, NUM_ROWS)
    if not rows:
        raise SystemExit("No valid rows were collected.")
    if len(rows) < NUM_ROWS:
        print(f"Warning: only {len(rows)} valid rows available (requested {NUM_ROWS}).")

    write_csv(rows, OUTPUT_PATH)
    print_summary(rows, scanned, OUTPUT_PATH)


if __name__ == "__main__":
    main()