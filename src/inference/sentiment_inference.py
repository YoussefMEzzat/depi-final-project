# LEGACY (kept for reference): first inference prototype.
# Superseded by src/inference/sentiment_model.py + src/pipeline.py (used by the Airflow DAG).
# Its SST-2 model is binary (no NEUTRAL class), which does not meet FR-2.1, and it writes to the
# separate table review_sentiments instead of enriched_feedback.
import os
import torch
import psycopg2
from psycopg2.extras import execute_batch
from dotenv import load_dotenv
from transformers import pipeline

load_dotenv()

MODEL_NAME = "distilbert/distilbert-base-uncased-finetuned-sst-2-english"
BATCH_SIZE = 128


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "reviews_db"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


def ensure_output_table(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS review_sentiments (
                source_review_id TEXT PRIMARY KEY,
                sentiment_label TEXT NOT NULL,
                sentiment_score REAL NOT NULL,
                model_name TEXT NOT NULL
            );
        """)
    conn.commit()


def upsert_sentiments(conn, rows):
    sql = """
        INSERT INTO review_sentiments (source_review_id, sentiment_label, sentiment_score, model_name)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (source_review_id) DO UPDATE SET
            sentiment_label = EXCLUDED.sentiment_label,
            sentiment_score = EXCLUDED.sentiment_score,
            model_name = EXCLUDED.model_name;
    """
    with conn.cursor() as cur:
        execute_batch(cur, sql, rows, page_size=256)
    conn.commit()


def run_inference(limit: int | None = None, skip_existing: bool = True):
    device = 0 if torch.cuda.is_available() else -1
    print(f"Using device: {'GPU (CUDA)' if device == 0 else 'CPU'}")

    clf = pipeline(
        "sentiment-analysis",
        model=MODEL_NAME,
        truncation=True,
        max_length=512,
        device=device,
    )

    conn = get_connection()
    ensure_output_table(conn)

    if skip_existing:
        query = """
            SELECT c.source_review_id, c.review
            FROM clean_reviews c
            LEFT JOIN review_sentiments s
                ON c.source_review_id = s.source_review_id
                AND s.model_name = %s
            WHERE c.review IS NOT NULL
              AND BTRIM(c.review) <> ''
              AND s.source_review_id IS NULL
        """
        params = (MODEL_NAME,)
    else:
        query = """
            SELECT source_review_id, review
            FROM clean_reviews
            WHERE review IS NOT NULL AND BTRIM(review) <> ''
        """
        params = ()

    if limit is not None:
        query += f" LIMIT {int(limit)}"

    with conn.cursor() as cur:
        cur.execute(query, params)

        rows_to_save = []
        batch_texts = []
        batch_ids = []
        processed_count = 0

        while True:
            rows = cur.fetchmany(BATCH_SIZE)
            if not rows:
                break

            for rev_id, text in rows:
                batch_ids.append(rev_id)
                batch_texts.append(str(text))

            preds = clf(batch_texts, batch_size=BATCH_SIZE)
            for rev_id, pred in zip(batch_ids, preds):
                rows_to_save.append(
                    (rev_id, pred["label"], float(pred["score"]), MODEL_NAME)
                )

            processed_count += len(rows)
            if processed_count % 1024 < BATCH_SIZE:
                print(f"Processed {processed_count} new rows...")

            batch_ids.clear()
            batch_texts.clear()

            if len(rows_to_save) >= 512:
                upsert_sentiments(conn, rows_to_save)
                rows_to_save.clear()

        if rows_to_save:
            upsert_sentiments(conn, rows_to_save)

    conn.close()
    print(f"Done! {processed_count} new sentiment results saved to review_sentiments.")


if __name__ == "__main__":
    run_inference(limit=None, skip_existing=True)