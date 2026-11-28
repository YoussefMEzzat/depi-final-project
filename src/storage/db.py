"""PostgreSQL connection + schema helpers."""
from contextlib import contextmanager

import psycopg2

from src import config

# Executed in order; every file is idempotent (IF NOT EXISTS / CREATE OR REPLACE).
SCHEMA_FILES = [
    "01_schema.sql",
    "02_views.sql",
    "03_clean_reviews.sql",
    "04_warehouse.sql",
    "05_warehouse_views.sql",
]


def get_connection():
    missing = [k for k in ("dbname", "user") if not config.POSTGRES.get(k)]
    if missing:
        raise RuntimeError(f"Missing Postgres settings in .env: {missing}")
    return psycopg2.connect(**config.POSTGRES)


@contextmanager
def connection():
    """Yields a connection; commits on success, rolls back on error, always closes."""
    conn = get_connection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_schema(conn) -> None:
    with conn.cursor() as cur:
        for name in SCHEMA_FILES:
            cur.execute((config.SQL_DIR / name).read_text(encoding="utf-8"))
