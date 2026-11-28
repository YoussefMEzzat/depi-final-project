# AI FOR FEEDBACK

**AI-Enhanced Customer Feedback Data Pipeline**

DEPI (Digital Egypt Pioneers Initiative) · Microsoft Data Engineer Track · Graduation Project 07

A scheduled, AI-powered ETL pipeline that turns unstructured customer reviews into traceable sentiment records, SQL-ready summaries, and an analytics dashboard.

> **Status:** Ingestion, cleaning, ETL, data warehouse, Airflow DAG, model evaluation and dashboard implemented (M1–M4). Remaining: run evidence, manual-label evaluation sample, final report.

---

## Table of Contents

- [Problem](#problem)
- [Solution](#solution)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Data Model](#data-model)
- [Data Quality Rules](#data-quality-rules)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Roadmap](#roadmap)
- [Success Criteria](#success-criteria)
- [Scope](#scope)
- [Team](#team)
- [Documentation](#documentation)

---

## Problem

Companies receive thousands of customer reviews and support comments as unstructured text. Reading them manually is slow, and raw feedback contains duplicates, missing values, inconsistent formatting, and entries that AI models may not process reliably. Analysts need a dependable pipeline that preserves the raw message, produces clear sentiment labels, and stores results in a structured database for repeatable analysis.

## Solution

```
CSV ingestion → Validation → Cleaning / Deduplication → Hugging Face sentiment inference
              → PostgreSQL storage → SQL / Pandas aggregation → Dashboard
```

All steps are orchestrated and monitored by **Apache Airflow**.

**Key outputs**

- Raw and enriched datasets, kept separately
- Per-record sentiment (Positive / Neutral / Negative) with score, model ID, and processing timestamp
- An error table for invalid rows and failed inference (never given a fabricated label)
- Aggregated views by product, category, date, and sentiment
- An analytics dashboard

**Optional extension (only after the mandatory scope is done):** LLM/LangChain extraction of structured fields (`product`, `issue_type`, `complaint`, `requested_action`) from free-form feedback.

## Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│     APACHE AIRFLOW · scheduling · retries · logging · quality gates │
└────────────────────────────────────────────────────────────────────┘
   01 INGEST      02 PREPARE        03 AI MODEL        04 STORE        05 ANALYZE
   CSV reviews →  Validate/clean →  Tokenize/classify → PostgreSQL  →  SQL + dashboard
   schema check   normalize/dedup   HF sentiment        raw/enriched    by product/date/
                                                        /runs           sentiment

   processing_errors : invalid rows & failed inference are logged
   processing_runs   : received / processed / rejected counts reconciled per batch
```

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion & cleaning | Python, Pandas |
| AI inference | Hugging Face Transformers |
| Storage | PostgreSQL + SQL |
| Orchestration | Apache Airflow |
| Reporting | Power BI or Matplotlib |
| Collaboration | Git / GitHub |

## Data Model

| Table | Role | Primary control |
|---|---|---|
| `raw_feedback` | Unmodified ingested reviews and source metadata | Preserve originals; track source IDs / batches |
| `enriched_feedback` | Cleaned text and AI sentiment results | Unique source keys, model ID, timestamp |
| `processing_runs` | Batch counts, duration, run status | Reconcile received / processed / rejected counts |
| `processing_errors` | Invalid records and model/database failures | Reason, source ID, run ID, no secrets |

**Proposed minimum schema**

| Field | Type / Example | Purpose |
|---|---|---|
| `source_review_id` | Text | Stable source identifier, unique when available |
| `product` | Text | Product-level summaries (optional) |
| `category` | Text | Source category (optional) |
| `original_text` | Text | Feedback preserved as received |
| `cleaned_text` | Text | Text after documented normalization |
| `sentiment` | Text (`POSITIVE`) | Predicted label |
| `sentiment_score` | Numeric | Model score as returned (not assumed to be a calibrated probability) |
| `model_id` | Text | Exact model identifier / version |
| `processed_at` | Timestamp | Processing time |
| `processing_status` | Text (`success` / `failed`) | Tracking and failure investigation |

The final schema will be validated against the selected dataset.

## Data Quality Rules

1. Reject or quarantine records with missing identifiers or empty text, and log the reason.
2. Preserve original text; normalize into a separate field without removing meaning-bearing negation or punctuation.
3. Define duplicate handling explicitly (stable source ID, or a documented field combination).
4. Use primary/unique constraints and idempotent upserts.
5. If inference fails, record the failure and retry per policy. Never silently assign a sentiment label.
6. Track rows received, invalid, duplicate, enriched, and failed so every batch can be reconciled.

## Project Structure

```
.
├── dags/feedback_etl_dag.py      # Airflow DAG
├── src/
│   ├── config.py                 # all settings from .env
│   ├── pipeline.py               # ETL steps + quality gates (used by DAG and CLI)
│   ├── run_pipeline.py           # run the whole ETL once without Airflow
│   ├── ingestion/csv_reader.py   # chunked CSV reader, schema + row validation, dedup
│   ├── preprocessing/text_cleaning.py
│   ├── inference/sentiment_model.py   # 3-class HF model, failure isolation
│   └── storage/db.py             # connection + schema init
├── sql/
│   ├── 01_schema.sql             # raw / enriched / runs / errors
│   ├── 02_views.sql              # summaries + reconciliation views
│   ├── 03_clean_reviews.sql
│   ├── 04_warehouse.sql          # dw star schema
│   ├── 05_warehouse_views.sql    # dashboard marts
│   └── warehouse_load.sql        # incremental fact/dim load
├── dashboard/app.py              # Streamlit dashboard
├── data/labels/                  # human-labeled evaluation sample + labeling guide
├── tests/                        # unit + end-to-end + failure-scenario tests
├── docker/  docker-compose.yml   # Airflow + PostgreSQL stack
├── data cleaning/                # cleaning notebooks
├── all_reviews_combined.csv      # 94,998 cleaned reviews (pipeline input)
├── .env.example
└── requirements.txt
```

## Getting Started

### Option A — Docker (Airflow + PostgreSQL, recommended)

Needs Docker Desktop. The first build downloads PyTorch (CPU) and takes a few minutes.

```bash
git clone https://github.com/sayedelakabawy/depi-final-project.git
cd depi-final-project
cp .env.example .env          # set POSTGRES_PASSWORD
docker compose up -d --build
```

1. Open **http://localhost:8080** (Airflow), enable the DAG **`ai_for_feedback_etl`** and click ▶ Trigger.
2. The first run downloads the sentiment model (~500 MB) and enriches `INFERENCE_MAX_ROWS` reviews (default 5,000). Every later run continues with the next pending reviews. To process a different amount, use *Trigger with config* → `{"max_rows": 1000}` (`0` = all).
3. Open the dashboard at **http://localhost:8501**. Power BI can also connect to `localhost:5433` (database from `.env`) and import the views in schema `dw`.

### Option B — Local Python, no Airflow

```bash
python -m venv .venv && .venv\Scripts\activate      # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env                                 # point it at your PostgreSQL
python -m src.run_pipeline --max-rows 500           # same steps as the DAG, run once
streamlit run dashboard/app.py                       # dashboard on http://localhost:8501
```

### Tests

```bash
pytest tests                                         # unit tests (no DB needed)
TEST_POSTGRES_DB=feedback_test pytest tests          # + end-to-end test; DROPS all tables in that DB
```

## ETL Pipeline (Airflow DAG)

```
init_schema → start_run → ingest_csv → qg_ingestion → enrich_sentiment
            → qg_enrichment → load_warehouse → qg_warehouse → evaluate_model → finish_run
```

| Task | What it does |
|---|---|
| `init_schema` | Creates / upgrades all tables and views (idempotent SQL in `sql/`) |
| `start_run` | Opens a row in `processing_runs` for this Airflow run |
| `ingest_csv` | Reads the CSV in chunks, validates each row, logs rejects to `processing_errors`, inserts new rows into `raw_feedback` (duplicates skipped). One transaction: a retry starts clean |
| `qg_ingestion` | Quality gate: `received = invalid + duplicate + inserted`, invalid ratio ≤ 5 %, no empty ids/text |
| `enrich_sentiment` | Cleans text into `cleaned_text` (original kept), runs the 3-class Hugging Face model, upserts `enriched_feedback`. A crashing batch is retried row by row; a failing row is retried on later runs up to `MAX_RETRIES`, then marked `failed`, **never given a label** |
| `qg_enrichment` | Every enriched row has label, score, model id and timestamp; raw ↔ enriched statuses match; failed ratio ≤ 5 % |
| `load_warehouse` | Incremental upsert into the `dw` star schema (`sql/warehouse_load.sql`) |
| `qg_warehouse` | Fact rows = successful enriched rows; sentiment distribution matches |
| `evaluate_model` | Accuracy, macro-F1, per-class P/R/F1 and confusion matrix, saved in `dw.model_evaluation` against two references: the **human-labeled sample** (`data/labels/`, ground truth) and the star-rating band (proxy only, NFR-08) |
| `finish_run` | Marks the run `success`. Any failed task marks it `failed` with the reason |

All tasks retry twice (2 min apart). `max_active_runs=1`, schedule `@daily` (`ETL_SCHEDULE`).

**Model:** `cardiffnlp/twitter-roberta-base-sentiment-latest` (POSITIVE / NEUTRAL / NEGATIVE). FR-2.1 needs three classes, so the pipeline refuses binary models such as `distilbert-base-uncased-finetuned-sst-2-english` (used by the earlier script in `src/inference/sentiment_inference.py`). Change it with `MODEL_ID` in `.env`.

## Data Warehouse (schema `dw`)

Star schema; grain = one successfully enriched review.

```
                  dim_date
                     │
   dim_product ── fact_review_sentiment ── dim_sentiment
                  │                  │
              dim_model          dim_rating
```

| Table | Content |
|---|---|
| `fact_review_sentiment` | `source_review_id` (PK), FKs, `sentiment_score`, `review_length`, `processed_at`, `run_id` |
| `dim_date` | `YYYYMMDD` key, year / quarter / month / `year_month` / weekday; key `-1` = unknown (food reviews have no date) |
| `dim_product` | `product_id` (item_id / ASIN), `category` (`food` / `product`) |
| `dim_sentiment` | NEGATIVE / NEUTRAL / POSITIVE with value −1 / 0 / +1 |
| `dim_model` | Model id used for each prediction |
| `dim_rating` | Star rating 1–5 and its band (proxy only, not ground truth) |

**Views for the dashboard:** `dw.v_review_sentiment` (flat table for Power BI), `dw.v_sentiment_by_month`, `dw.v_product_sentiment` (net sentiment, % negative, avg rating), `dw.v_category_sentiment`, `dw.v_model_vs_rating` (confusion-matrix input), `dw.v_pipeline_runs`.
**Dashboard (`dashboard/app.py`, Streamlit):** Overview (KPIs, sentiment by category, monthly trend), Products (most negative / positive, net sentiment vs rating), Model evaluation (metrics + confusion matrix), Pipeline health (reconciliation, runs, errors). Every chart has hover tooltips and a data-table view.

**Ground-truth evaluation sample:** `data/labels/labeling_sample.csv` holds 300 reviews (balanced by category and star rating). Label them as described in [`data/labels/README.md`](data/labels/README.md) and save as `manual_labels.csv`; the next DAG run enriches them first and reports metrics against them.

**Performance baseline (NFR-03):** every run stores the inference time; `dw.v_pipeline_runs.rows_per_sec` and the dashboard's *Pipeline health* tab show reviews/second on the machine that ran it.

**Reconciliation:** `v_run_reconciliation` (per run, `diff` must be 0) and `v_source_reconciliation` (raw = enriched + failed + pending).

## Roadmap

| Period | Work package | Checkpoint |
|---|---|---|
| 19–31 Oct | Kickoff: dataset permissions, requirements, roles, repo, architecture, quality rules | **M0** Agreed scope, schema draft, backlog, sample data |
| 1–12 Nov | CSV ingestion, raw storage, schema checks, invalid/duplicate handling | **M1** Reproducible ingestion and cleaning tests |
| 13–24 Nov | Select a documented 3-class model, tokenize, benchmark, validate output | **M2** AI enrichment module + baseline evaluation |
| 25 Nov – 8 Dec | Enriched/error tables, idempotent loads, SQL summaries, integration | **M3** Queryable raw/enriched records, reconciliation |
| 9–17 Dec | Airflow DAG, retries, logs, quality gates, dashboard | **M4** Complete scheduled ETL run with dashboard evidence |
| 18–23 Dec | End-to-end tests, failure recovery, feature freeze, README, screenshots | **M5** Feature freeze + acceptance-test evidence |
| 24–30 Dec | Final review, rehearsal, packaging, sign-off, submission | **M6** Final repo, report, screenshots, demo |

Optional features are frozen by **17 December**. Final submission is planned for the last week of December 2026 (exact date to be confirmed).

## Success Criteria

| Measure | Target |
|---|---|
| Data integrity | 0 duplicate source IDs in curated data; original and cleaned text retained |
| Traceability | 100% of source rows reconciled as enriched, rejected, failed, or pending |
| AI output completeness | Every successful row has label, model ID, timestamp, and score |
| Model evaluation | Confusion matrix, accuracy, and macro-F1 on an agreed labeled sample |
| Pipeline reliability | 5 consecutive successful controlled end-to-end runs |
| Idempotent recovery | Re-running the same batch creates no extra curated records |
| Analytics readiness | Summaries/visuals by product, category, date, and sentiment |
| Reproducibility | Another teammate can run the sample workflow from this README |

## Scope

| In scope | Out of scope / future |
|---|---|
| Batch processing of permitted CSV reviews; validation, normalization, deduplication | Real-time chat monitoring and live streaming |
| Pre-trained 3-class sentiment classifier with evaluation | Training an LLM from scratch; guaranteed multilingual support |
| PostgreSQL raw / enriched / error datasets and SQL analyses | Enterprise-scale or cloud production deployment, high availability |
| Airflow scheduling, quality rules, error logging, dashboard, docs | Optional: LLM/LangChain extraction, ticket automation, agent responses |

## Team

| Member | Role |
|---|---|
| Omar Samir Abdelnabi Sharaf | Team Leader: project coordination and integration |
| Sayed Badawy Farouk Ahmed | Data ingestion and text preprocessing |
| Omar Mahmoud Ahmed Omar Abdelbaq | AI / NLP inference and evaluation |
| Youssef Mohammed Ezzat | Database architecture and data quality |
| Amr Yasser Elhabashy | Airflow orchestration and analytics dashboard |

## Documentation

Full project documentation (planning, literature review, requirements) is in `docs/AI_FOR_FEEDBACK_Project_Documentation.pdf`.

## Security & Privacy

- Credentials are never committed; use `.env` (see `.env.example`).
- Only public, permitted, or synthetic datasets are used; dataset and model licenses are checked before distribution.
- Personal data is redacted from logs and screenshots.

---

*Digital Egypt Pioneers Initiative (DEPI) · Data Engineering Graduation Project · October 2026*
