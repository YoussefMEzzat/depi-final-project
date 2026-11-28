-- Incremental, idempotent load: enriched_feedback -> dw star schema.
-- Re-running loads nothing new; a review re-scored later (newer processed_at) is updated in place.

-- 1. Dimensions -------------------------------------------------------------
INSERT INTO dw.dim_date (date_key, full_date, year, quarter, month, month_name,
                         year_month, day, day_of_week, day_name, is_weekend)
SELECT DISTINCT
       TO_CHAR(d, 'YYYYMMDD')::INT,
       d,
       EXTRACT(YEAR    FROM d)::SMALLINT,
       EXTRACT(QUARTER FROM d)::SMALLINT,
       EXTRACT(MONTH   FROM d)::SMALLINT,
       TRIM(TO_CHAR(d, 'Month')),
       TO_CHAR(d, 'YYYY-MM'),
       EXTRACT(DAY     FROM d)::SMALLINT,
       EXTRACT(ISODOW  FROM d)::SMALLINT,
       TRIM(TO_CHAR(d, 'Day')),
       EXTRACT(ISODOW  FROM d) IN (6, 7)
FROM (SELECT DISTINCT review_date AS d FROM enriched_feedback WHERE review_date IS NOT NULL) x
ON CONFLICT (date_key) DO NOTHING;

INSERT INTO dw.dim_product (product_id, category)
SELECT DISTINCT COALESCE(product, 'Unknown'), COALESCE(category, 'Unknown')
FROM enriched_feedback
ON CONFLICT (product_id, category) DO NOTHING;

INSERT INTO dw.dim_model (model_id)
SELECT DISTINCT model_id FROM enriched_feedback
ON CONFLICT (model_id) DO NOTHING;

-- 2. Fact ---------------------------------------------------------------------
INSERT INTO dw.fact_review_sentiment
      (source_review_id, date_key, product_key, sentiment_key, model_key, rating_key,
       sentiment_score, review_length, processed_at, run_id)
SELECT e.source_review_id,
       COALESCE(TO_CHAR(e.review_date, 'YYYYMMDD')::INT, -1),
       p.product_key,
       s.sentiment_key,
       m.model_key,
       e.rating,
       e.sentiment_score,
       LENGTH(e.cleaned_text),
       e.processed_at,
       e.run_id
FROM enriched_feedback e
JOIN dw.dim_product   p ON p.product_id = COALESCE(e.product, 'Unknown')
                       AND p.category   = COALESCE(e.category, 'Unknown')
JOIN dw.dim_sentiment s ON s.sentiment_label = e.sentiment
JOIN dw.dim_model     m ON m.model_id = e.model_id
LEFT JOIN dw.fact_review_sentiment f ON f.source_review_id = e.source_review_id
WHERE e.processing_status = 'success'
  AND (f.source_review_id IS NULL OR f.processed_at < e.processed_at)
ON CONFLICT (source_review_id) DO UPDATE SET
    date_key        = EXCLUDED.date_key,
    product_key     = EXCLUDED.product_key,
    sentiment_key   = EXCLUDED.sentiment_key,
    model_key       = EXCLUDED.model_key,
    rating_key      = EXCLUDED.rating_key,
    sentiment_score = EXCLUDED.sentiment_score,
    review_length   = EXCLUDED.review_length,
    processed_at    = EXCLUDED.processed_at,
    run_id          = EXCLUDED.run_id,
    loaded_at       = now();
