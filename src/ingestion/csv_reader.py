"""Extract: read the reviews CSV in chunks and validate each row (FR-1, DQ rules 1 & 3)."""
from dataclasses import dataclass, field
from typing import Iterator

import pandas as pd

REQUIRED_COLUMNS = ["id", "source", "item_id", "review", "rating", "date"]
VALID_SOURCES = {"food", "product"}


class SchemaError(Exception):
    """The input file does not have the expected columns (quality gate: schema consistency)."""


@dataclass
class ValidationResult:
    valid: pd.DataFrame
    # (source_review_id or None, reason) for every rejected row
    rejected: list[tuple[str | None, str]] = field(default_factory=list)
    duplicates_in_file: int = 0


def check_schema(columns) -> None:
    missing = [c for c in REQUIRED_COLUMNS if c not in columns]
    if missing:
        raise SchemaError(f"Input CSV is missing required columns: {missing}")


def read_chunks(path: str, chunk_size: int) -> Iterator[pd.DataFrame]:
    """Yields DataFrame chunks with every column read as text (no silent type coercion)."""
    header = pd.read_csv(path, nrows=0).columns
    check_schema(header)
    yield from pd.read_csv(
        path, dtype=str, keep_default_na=False, chunksize=chunk_size, encoding="utf-8"
    )


def _reason(row) -> str | None:
    if not row["id"].strip():
        return "missing source_review_id"
    if not row["review"].strip():
        return "empty review text"
    if not row["item_id"].strip():
        return "missing item_id (product)"
    if row["source"].strip().lower() not in VALID_SOURCES:
        return f"unknown source '{row['source']}'"
    try:
        r = int(float(row["rating"]))
    except ValueError:
        return f"non-numeric rating '{row['rating']}'"
    if not 1 <= r <= 5:
        return f"rating out of range: {r}"
    return None


def validate_chunk(df: pd.DataFrame, seen_ids: set[str]) -> ValidationResult:
    """Splits a chunk into valid rows and rejected rows (with reasons).

    Rows whose id was already seen earlier in this file are counted as duplicates;
    `seen_ids` is updated in place so duplicates are detected across chunks.
    """
    df = df[REQUIRED_COLUMNS].copy()
    reasons = df.apply(_reason, axis=1)
    bad = reasons.notna()
    rejected = [
        (row_id.strip() or None, reason)
        for row_id, reason in zip(df.loc[bad, "id"], reasons[bad])
    ]

    good = df[~bad].copy()
    good["id"] = good["id"].str.strip()
    good["source"] = good["source"].str.strip().str.lower()
    good["rating"] = good["rating"].astype(float).astype(int)

    dup_mask = good["id"].duplicated() | good["id"].isin(seen_ids)
    seen_ids.update(good["id"])
    return ValidationResult(
        valid=good[~dup_mask], rejected=rejected, duplicates_in_file=int(dup_mask.sum())
    )
