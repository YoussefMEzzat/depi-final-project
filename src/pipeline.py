"""ETL steps shared by the Airflow DAG and the command-line runner.

Each step is a plain function that talks to PostgreSQL and is safe to retry:
  init_db -> start_run -> ingest -> quality_gate_ingestion -> enrich
          -> quality_gate_enrichment -> load_warehouse -> quality_gate_warehouse -> finish_run
Data moves between steps through the database, not through Airflow XCom.
"""
import logging
import time

from psycopg2.extras import execute_values

from src import config
from src.ingestion.csv_reader import read_chunks, validate_chunk
from src.inference.sentiment_model import SentimentModel
from src.preprocessing.text_cleaning import clean_text, parse_review_date
from src.storage.db import connection, init_schema

log = logging.getLogger(__name__)


class QualityGateError(Exception):
    """A data-quality gate failed; the run stops and is marked failed (FR-4.2)."""


# ---------------------------------------------------------------------------
# Run bookkeeping
# ---------------------------------------------------------------------------
def init_db() -> None:
    with connection() as conn:
        init_schema(conn)
    log.info("Schema ready (raw/enriched/tracking + dw star schema)")
    load_manual_labels()


def load_manual_labels(path: str | None = None) -> int:
    """Loads the human-labeled sample (if the file exists). Re-run safe: the table mirrors the file."""
    import os

    import pandas as pd
    from src.inference.sentiment_model import normalize_label

    path = path or config.MANUAL_LABELS_PATH
    if not os.path.exists(path):
        log.info("No manual labels file at %s (optional)", path)
        return 0
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    rows, skipped = [], 0
    for sid, label, labeler in zip(df["source_review_id"], df["manual_label"], df.get("labeler", [""] * len(df))):
        if not label.strip():
            continue
        try:
            rows.append((sid.strip(), normalize_label(label), labeler.strip() or None))
        except ValueError:
            skipped += 1
    with connection() as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE manual_labels")
        if rows:
            execute_values(cur, "INSERT INTO manual_labels (source_review_id, label, labeler) VALUES %s "
                                "ON CONFLICT (source_review_id) DO UPDATE SET label = EXCLUDED.label, "
                                "labeler = EXCLUDED.labeler", rows)
    log.info("Manual labels loaded: %d (skipped %d unrecognized)", len(rows), skipped)
    return len(rows)


def start_run(run_id: str) -> None:
    with connection() as conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO processing_runs (run_id) VALUES (%s)
            ON CONFLICT (run_id) DO UPDATE SET
                status = 'running', started_at = now(), finished_at = NULL,
                error_message = NULL, rows_received = 0, rows_invalid = 0,
                rows_duplicate = 0, rows_inserted = 0, rows_enriched = 0, rows_failed = 0
        """, (run_id,))


def finish_run(run_id: str, status: str = "success", error: str | None = None) -> None:
    with connection() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE processing_runs
            SET status = %s, finished_at = now(), error_message = %s
            WHERE run_id = %s
        """, (status, (error or None) and error[:1000], run_id))


def _log_errors(cur, run_id: str, stage: str, rows: list[tuple], attempt: int | None = None) -> None:
    if rows:
        execute_values(cur, """
            INSERT INTO processing_errors (run_id, source_review_id, stage, reason, attempt)
            VALUES %s""", [(run_id, sid, stage, reason, attempt) for sid, reason in rows])


# ---------------------------------------------------------------------------
# 1. Extract + validate + load raw
# ---------------------------------------------------------------------------
def ingest(run_id: str, csv_path: str | None = None) -> dict:
    """Reads the CSV, rejects invalid rows (logged), skips duplicates, stores raw rows.

    One transaction: if the task fails mid-file, nothing is half-written and the
    Airflow retry starts clean. Rows already in raw_feedback count as duplicates.
    """
    csv_path = csv_path or config.INPUT_CSV_PATH
    stats = dict(received=0, invalid=0, duplicate=0, inserted=0)
    seen: set[str] = set()

    with connection() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM processing_errors WHERE run_id = %s AND stage = 'validation'", (run_id,))
        for chunk in read_chunks(csv_path, config.CSV_CHUNK_SIZE):
            res = validate_chunk(chunk, seen)
            stats["received"] += len(chunk)
            stats["invalid"] += len(res.rejected)
            _log_errors(cur, run_id, "validation", res.rejected)

            v = res.valid
            rows = list(zip(v["id"], v["item_id"], v["source"], v["review"],
                            v["date"], v["rating"].astype(int), [run_id] * len(v)))
            inserted = execute_values(cur, """
                INSERT INTO raw_feedback (source_review_id, product, category, original_text,
                                          review_date_raw, rating, run_id)
                VALUES %s
                ON CONFLICT (source_review_id) DO NOTHING
                RETURNING 1""", rows, page_size=1000, fetch=True) if rows else []
            stats["inserted"] += len(inserted)
            stats["duplicate"] += res.duplicates_in_file + (len(rows) - len(inserted))

        cur.execute("""
            UPDATE processing_runs SET rows_received = %(received)s, rows_invalid = %(invalid)s,
                   rows_duplicate = %(duplicate)s, rows_inserted = %(inserted)s
            WHERE run_id = %(run_id)s""", {**stats, "run_id": run_id})
    log.info("Ingestion %s: %s", run_id, stats)
    return stats


def quality_gate_ingestion(run_id: str) -> dict:
    with connection() as conn, conn.cursor() as cur:
        cur.execute("""SELECT rows_received, rows_invalid, rows_duplicate, rows_inserted
                       FROM processing_runs WHERE run_id = %s""", (run_id,))
        received, invalid, duplicate, inserted = cur.fetchone()
        cur.execute("""SELECT COUNT(*) FROM raw_feedback
                       WHERE source_review_id IS NULL OR original_text IS NULL
                          OR BTRIM(original_text) = ''""")
        bad_raw = cur.fetchone()[0]

    checks = {
        "file is not empty": received > 0,
        "received = invalid + duplicate + inserted": received == invalid + duplicate + inserted,
        f"invalid ratio <= {config.MAX_INVALID_RATIO:.0%}": invalid <= config.MAX_INVALID_RATIO * max(received, 1),
        "raw_feedback has no empty ids/text": bad_raw == 0,
    }
    return _assert_checks("ingestion", checks)


# ---------------------------------------------------------------------------
# 2. Transform + AI enrichment
# ---------------------------------------------------------------------------
_UPSERT_ENRICHED = """
    INSERT INTO enriched_feedback (source_review_id, product, category, review_date, rating,
                                   original_text, cleaned_text, sentiment, sentiment_score,
                                   model_id, processed_at, processing_status, run_id)
    VALUES %s
    ON CONFLICT (source_review_id) DO UPDATE SET
        cleaned_text = EXCLUDED.cleaned_text, sentiment = EXCLUDED.sentiment,
        sentiment_score = EXCLUDED.sentiment_score, model_id = EXCLUDED.model_id,
        processed_at = EXCLUDED.processed_at, processing_status = EXCLUDED.processing_status,
        run_id = EXCLUDED.run_id, rating = EXCLUDED.rating, review_date = EXCLUDED.review_date
"""


def enrich(run_id: str, max_rows: int | None = None, model: SentimentModel | None = None,
           chunk_size: int = 256) -> dict:
    """Cleans pending raw rows and classifies them. Commits every chunk, so a retry
    resumes from the rows still 'pending' (no duplicates, no lost work)."""
    max_rows = config.INFERENCE_MAX_ROWS if max_rows is None else max_rows
    model = model or SentimentModel(config.MODEL_ID, config.MAX_TOKENS, config.INFERENCE_BATCH_SIZE)
    stats = dict(selected=0, enriched=0, failed=0, retry_later=0)
    t0 = time.time()

    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT source_review_id, product, category, original_text, review_date_raw,
                       rating, inference_attempts
                FROM raw_feedback r WHERE status = 'pending'
                ORDER BY EXISTS (SELECT 1 FROM manual_labels m
                                 WHERE m.source_review_id = r.source_review_id) DESC, id {'LIMIT %s' if max_rows else ''}""", (max_rows,) if max_rows else None)
            pending = cur.fetchall()
        stats["selected"] = len(pending)
        log.info("Enriching %d pending rows with %s", len(pending), model.model_id)

        for start in range(0, len(pending), chunk_size):
            chunk = pending[start:start + chunk_size]
            by_id = {r[0]: r for r in chunk}
            cleaned = {r[0]: clean_text(r[3]) for r in chunk}

            empty = [(sid, "text empty after cleaning") for sid, t in cleaned.items() if not t]
            todo = [sid for sid, t in cleaned.items() if t]
            preds, failures = model.classify(todo, [cleaned[s] for s in todo]) if todo else ([], [])
            failures = [(f.source_review_id, f.reason) for f in failures] + empty

            with conn.cursor() as cur:
                if preds:
                    rows = []
                    for p in preds:
                        sid, product, category, original, date_raw, rating, _ = by_id[p.source_review_id]
                        rows.append((sid, product, category, parse_review_date(date_raw), rating,
                                     original, cleaned[sid], p.label, p.score, model.model_id,
                                     "success", run_id))
                    execute_values(cur, _UPSERT_ENRICHED, rows, page_size=500,
                                   template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now(),%s,%s)")
                    cur.execute("""UPDATE raw_feedback SET status = 'enriched', last_error = NULL,
                                       inference_attempts = inference_attempts + 1
                                   WHERE source_review_id = ANY(%s)""",
                                ([p.source_review_id for p in preds],))

                for sid, reason in failures:
                    attempt = by_id[sid][6] + 1
                    final = attempt >= config.MAX_RETRIES or reason == "text empty after cleaning"
                    cur.execute("""UPDATE raw_feedback SET inference_attempts = %s, last_error = %s,
                                       status = %s WHERE source_review_id = %s""",
                                (attempt, reason, "failed" if final else "pending", sid))
                    _log_errors(cur, run_id, "inference", [(sid, reason)], attempt)
                    stats["failed" if final else "retry_later"] += 1

                stats["enriched"] += len(preds)
                cur.execute("""UPDATE processing_runs SET rows_enriched = %s, rows_failed = %s
                               WHERE run_id = %s""", (stats["enriched"], stats["failed"], run_id))
            conn.commit()
            done = start + len(chunk)
            log.info("  %d/%d rows | %.1f rows/s", done, len(pending), done / max(time.time() - t0, 1e-6))

    seconds = round(time.time() - t0, 1)
    stats["seconds"] = seconds
    stats["rows_per_sec"] = round((stats["enriched"] + stats["failed"] + stats["retry_later"]) / seconds, 2) if seconds else None
    with connection() as conn, conn.cursor() as cur:
        cur.execute("UPDATE processing_runs SET enrich_seconds = %s WHERE run_id = %s", (seconds, run_id))
    log.info("Enrichment %s: %s", run_id, stats)
    return stats


def quality_gate_enrichment(run_id: str) -> dict:
    with connection() as conn, conn.cursor() as cur:
        cur.execute("""SELECT COUNT(*) FROM enriched_feedback
                       WHERE sentiment IS NULL OR sentiment_score IS NULL OR model_id IS NULL
                          OR processed_at IS NULL OR cleaned_text = '' OR original_text IS NULL""")
        incomplete = cur.fetchone()[0]
        cur.execute("""SELECT
                         (SELECT COUNT(*) FROM raw_feedback r LEFT JOIN enriched_feedback e USING (source_review_id)
                          WHERE r.status = 'enriched' AND e.source_review_id IS NULL),
                         (SELECT COUNT(*) FROM enriched_feedback e LEFT JOIN raw_feedback r USING (source_review_id)
                          WHERE r.source_review_id IS NULL OR r.status <> 'enriched')""")
        missing_enriched, orphan_enriched = cur.fetchone()
        cur.execute("SELECT rows_enriched, rows_failed FROM processing_runs WHERE run_id = %s", (run_id,))
        enriched, failed = cur.fetchone()

    processed = enriched + failed
    checks = {
        "every enriched row has label, score, model id, timestamp": incomplete == 0,
        "every raw row marked 'enriched' exists in enriched_feedback": missing_enriched == 0,
        "no enriched row without a matching raw row": orphan_enriched == 0,
        f"failed ratio <= {config.MAX_FAILED_RATIO:.0%}": failed <= config.MAX_FAILED_RATIO * max(processed, 1),
    }
    return _assert_checks("enrichment", checks)


# ---------------------------------------------------------------------------
# 3. Load the warehouse
# ---------------------------------------------------------------------------
def load_warehouse(run_id: str) -> dict:
    sql = (config.SQL_DIR / "warehouse_load.sql").read_text(encoding="utf-8")
    with connection() as conn, conn.cursor() as cur:
        cur.execute(sql)
        cur.execute("SELECT COUNT(*) FROM dw.fact_review_sentiment WHERE run_id = %s", (run_id,))
        from_this_run = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM dw.fact_review_sentiment")
        total = cur.fetchone()[0]
    stats = {"fact_rows_from_this_run": from_this_run, "fact_rows_total": total}
    log.info("Warehouse %s: %s", run_id, stats)
    return stats


def quality_gate_warehouse(run_id: str) -> dict:
    with connection() as conn, conn.cursor() as cur:
        cur.execute("""SELECT (SELECT COUNT(*) FROM enriched_feedback WHERE processing_status = 'success'),
                              (SELECT COUNT(*) FROM dw.fact_review_sentiment)""")
        enriched, facts = cur.fetchone()
        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT sentiment, COUNT(*) FROM enriched_feedback
                WHERE processing_status = 'success' GROUP BY sentiment
                EXCEPT
                SELECT s.sentiment_label, COUNT(*) FROM dw.fact_review_sentiment f
                JOIN dw.dim_sentiment s USING (sentiment_key) GROUP BY s.sentiment_label) x""")
        mismatched_labels = cur.fetchone()[0]
    checks = {
        "fact rows = successful enriched rows": enriched == facts,
        "sentiment distribution matches enriched_feedback": mismatched_labels == 0,
    }
    return _assert_checks("warehouse", checks)


# ---------------------------------------------------------------------------
# 4. Model evaluation
# ---------------------------------------------------------------------------
CLASSES = ("NEGATIVE", "NEUTRAL", "POSITIVE")


def compute_metrics(pairs: dict[tuple[str, str], int]) -> dict:
    """pairs[(actual, predicted)] = count  ->  accuracy, macro-F1, per-class P/R/F1."""
    n = sum(pairs.values())
    correct = sum(pairs.get((c, c), 0) for c in CLASSES)
    per_class = {}
    for c in CLASSES:
        tp = pairs.get((c, c), 0)
        pred = sum(v for (a, p), v in pairs.items() if p == c)
        support = sum(v for (a, p), v in pairs.items() if a == c)
        precision = tp / pred if pred else 0.0
        recall = tp / support if support else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        per_class[c] = {"precision": round(precision, 4), "recall": round(recall, 4),
                        "f1": round(f1, 4), "support": support}
    return {"n_reviews": n, "accuracy": round(correct / n, 4) if n else 0.0,
            "macro_f1": round(sum(v["f1"] for v in per_class.values()) / len(CLASSES), 4),
            "per_class": per_class}


def evaluate_model(run_id: str) -> dict:
    """Scores every model against two references and stores both in dw.model_evaluation:
    * 'manual_labels'      – the human-labeled sample (ground truth), when available;
    * 'rating_band_proxy'  – the star-rating band (proxy only, NFR-08)."""
    import json
    references = {
        "rating_band_proxy": "SELECT model_id, rating_band, predicted, review_count FROM dw.v_model_vs_rating",
        "manual_labels": "SELECT model_id, actual, predicted, review_count FROM dw.v_model_vs_manual",
    }
    results = {}
    with connection() as conn, conn.cursor() as cur:
        for reference, sql in references.items():
            cur.execute(sql)
            by_model: dict[str, dict] = {}
            for model_id, actual, predicted, count in cur.fetchall():
                by_model.setdefault(model_id, {})[(actual, predicted)] = count
            for model_id, pairs in by_model.items():
                m = compute_metrics(pairs)
                cur.execute("""INSERT INTO dw.model_evaluation
                                   (run_id, model_id, reference, n_reviews, accuracy, macro_f1, per_class)
                               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                            (run_id, model_id, reference, m["n_reviews"], m["accuracy"], m["macro_f1"],
                             json.dumps(m["per_class"])))
                key = f"{model_id} vs {reference}"
                results[key] = {k: m[k] for k in ("n_reviews", "accuracy", "macro_f1")}
                log.info("Evaluation %s: %s", key, results[key])
    if not any(k.endswith("manual_labels") for k in results):
        log.info("No manual-label evaluation yet (data/labels/manual_labels.csv missing or not enriched)")
    return results


# ---------------------------------------------------------------------------
def _assert_checks(gate: str, checks: dict[str, bool]) -> dict:
    for name, ok in checks.items():
        log.info("[%s gate] %-60s %s", gate, name, "PASS" if ok else "FAIL")
    failed = [n for n, ok in checks.items() if not ok]
    if failed:
        raise QualityGateError(f"{gate} quality gate failed: {failed}")
    return {n: "PASS" for n in checks}
