"""Create the schema and load all_reviews_combined.csv into PostgreSQL.

Usage:  python load_to_postgres.py [path/to/all_reviews_combined.csv]
Reads POSTGRES_HOST / PORT / DB / USER / PASSWORD from the environment (.env).
Safe to re-run: existing rows are skipped (ON CONFLICT DO NOTHING).
"""
import os
import sys
from pathlib import Path

import psycopg2

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

HERE = Path(__file__).resolve().parent
CSV = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "all_reviews_combined.csv"  # put the CSV next to this script, or pass its path

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=int(os.getenv("POSTGRES_PORT", 5432)),
    dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.getenv("POSTGRES_PASSWORD"),
)
with conn, conn.cursor() as cur:
    for name in ("01_schema.sql", "02_views.sql", "03_clean_reviews.sql"):
        cur.execute((HERE / "sql" / name).read_text(encoding="utf-8"))

    cur.execute("""
        CREATE TEMP TABLE stg (
            id TEXT, source TEXT, item_id TEXT, review TEXT, rating TEXT,
            date TEXT, date_clean TEXT, origin_file TEXT, original_id TEXT
        ) ON COMMIT DROP""")
    with open(CSV, encoding="utf-8") as f:
        # unquoted empty fields become NULL (date_clean for food rows)
        cur.copy_expert("COPY stg FROM STDIN WITH (FORMAT csv, HEADER true)", f)
    cur.execute("SELECT COUNT(*) FROM stg")
    staged = cur.fetchone()[0]

    cur.execute("""
        INSERT INTO clean_reviews
            (source_review_id, source, item_id, review, rating,
             review_date_raw, review_date, origin_file, original_id)
        SELECT id, source, item_id, review, rating::smallint,
               date, date_clean::date, origin_file, original_id
        FROM stg
        ON CONFLICT (source_review_id) DO NOTHING""")
    inserted = cur.rowcount
    cur.execute("SELECT COUNT(*) FROM clean_reviews")
    total = cur.fetchone()[0]

print(f"CSV rows: {staged} | newly inserted: {inserted} | clean_reviews total: {total}")
