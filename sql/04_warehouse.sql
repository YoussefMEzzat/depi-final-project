-- AI FOR FEEDBACK: analytical data warehouse (star schema) in schema "dw".
-- Grain of the fact table: one row per successfully enriched review.
--
--                 dim_date
--                    |
--   dim_product -- fact_review_sentiment -- dim_sentiment
--                 /         \
--          dim_model       dim_rating
--
-- Loaded incrementally from enriched_feedback by sql/warehouse_load.sql (idempotent).

CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key     INT PRIMARY KEY,          -- YYYYMMDD; -1 = unknown date (food reviews)
    full_date    DATE UNIQUE,
    year         SMALLINT,
    quarter      SMALLINT,
    month        SMALLINT,
    month_name   TEXT,
    year_month   TEXT,                     -- '2014-01' for monthly trend axes
    day          SMALLINT,
    day_of_week  SMALLINT,                 -- ISO: 1 = Monday
    day_name     TEXT,
    is_weekend   BOOLEAN
);
INSERT INTO dw.dim_date (date_key, month_name, year_month, day_name)
VALUES (-1, 'Unknown', 'Unknown', 'Unknown')
ON CONFLICT (date_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key  SERIAL PRIMARY KEY,
    product_id   TEXT NOT NULL,            -- item_id / ASIN from the source
    category     TEXT NOT NULL,            -- 'food' or 'product'
    UNIQUE (product_id, category)
);

CREATE TABLE IF NOT EXISTS dw.dim_sentiment (
    sentiment_key   SMALLINT PRIMARY KEY,
    sentiment_label TEXT UNIQUE NOT NULL,
    sentiment_value SMALLINT NOT NULL      -- -1 / 0 / +1, for net-sentiment measures
);
INSERT INTO dw.dim_sentiment VALUES
    (1, 'NEGATIVE', -1), (2, 'NEUTRAL', 0), (3, 'POSITIVE', 1)
ON CONFLICT (sentiment_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_model (
    model_key    SERIAL PRIMARY KEY,
    model_id     TEXT UNIQUE NOT NULL,
    first_seen   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dw.dim_rating (
    rating_key   SMALLINT PRIMARY KEY,     -- star rating 1..5
    rating_band  TEXT NOT NULL             -- 1-2 Negative, 3 Neutral, 4-5 Positive (proxy, not ground truth)
);
INSERT INTO dw.dim_rating VALUES
    (1, 'NEGATIVE'), (2, 'NEGATIVE'), (3, 'NEUTRAL'), (4, 'POSITIVE'), (5, 'POSITIVE')
ON CONFLICT (rating_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.fact_review_sentiment (
    source_review_id TEXT PRIMARY KEY,     -- degenerate dimension; guarantees no duplicates
    date_key         INT      NOT NULL REFERENCES dw.dim_date (date_key),
    product_key      INT      NOT NULL REFERENCES dw.dim_product (product_key),
    sentiment_key    SMALLINT NOT NULL REFERENCES dw.dim_sentiment (sentiment_key),
    model_key        INT      NOT NULL REFERENCES dw.dim_model (model_key),
    rating_key       SMALLINT REFERENCES dw.dim_rating (rating_key),
    sentiment_score  NUMERIC  NOT NULL,    -- as returned by the model (not a calibrated probability)
    review_length    INT      NOT NULL,
    processed_at     TIMESTAMPTZ NOT NULL,
    run_id           TEXT,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fact_date      ON dw.fact_review_sentiment (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_product   ON dw.fact_review_sentiment (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_sentiment ON dw.fact_review_sentiment (sentiment_key);

-- Model evaluation per run (FR-2 / success criterion "Model evaluation").
-- Reference = star-rating band (1-2 NEGATIVE, 3 NEUTRAL, 4-5 POSITIVE): a PROXY, not verified ground truth.
CREATE TABLE IF NOT EXISTS dw.model_evaluation (
    eval_id        BIGSERIAL PRIMARY KEY,
    run_id         TEXT,
    model_id       TEXT NOT NULL,
    reference      TEXT NOT NULL DEFAULT 'rating_band_proxy',
    n_reviews      INT  NOT NULL,
    accuracy       NUMERIC(6,4) NOT NULL,
    macro_f1       NUMERIC(6,4) NOT NULL,
    per_class      JSONB NOT NULL,       -- precision / recall / f1 / support per class
    evaluated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
