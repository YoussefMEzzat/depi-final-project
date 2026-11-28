"""Central configuration. All settings come from environment variables (.env)."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = PROJECT_ROOT / "sql"

POSTGRES = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", 5432)),
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

# ---- Ingestion -------------------------------------------------------------
INPUT_CSV_PATH = os.getenv("INPUT_CSV_PATH", str(PROJECT_ROOT / "all_reviews_combined.csv"))
CSV_CHUNK_SIZE = int(os.getenv("CSV_CHUNK_SIZE", 10_000))

# ---- AI inference ----------------------------------------------------------
# FR-2.1: the model must support three classes (binary SST-2 models have no Neutral).
MODEL_ID = os.getenv("MODEL_ID") or "cardiffnlp/twitter-roberta-base-sentiment-latest"
INFERENCE_BATCH_SIZE = int(os.getenv("INFERENCE_BATCH_SIZE", 16))
MAX_TOKENS = int(os.getenv("MAX_TOKENS", 512))
# Max pending rows enriched per pipeline run (0 = all). CPU inference on 95k
# reviews takes hours, so each scheduled run processes the next slice.
INFERENCE_MAX_ROWS = int(os.getenv("INFERENCE_MAX_ROWS", 5_000))
# A record whose inference failed is retried on later runs up to this many attempts,
# after which it is marked 'failed' (never given a fabricated label).
MAX_RETRIES = int(os.getenv("MAX_RETRIES", 3))

# ---- Evaluation ------------------------------------------------------------
MANUAL_LABELS_PATH = os.getenv("MANUAL_LABELS_PATH", str(PROJECT_ROOT / "data" / "labels" / "manual_labels.csv"))

# ---- Quality gates (FR-4.2) -------------------------------------------------
# A run fails its quality gate when more than this share of rows is rejected / fails.
MAX_INVALID_RATIO = float(os.getenv("MAX_INVALID_RATIO", 0.05))
MAX_FAILED_RATIO = float(os.getenv("MAX_FAILED_RATIO", 0.05))
