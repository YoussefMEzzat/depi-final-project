-- Data marts on top of the star schema, ready for Power BI / Matplotlib (FR-3.2, FR-3.3).

-- Denormalized fact: the easiest single table to import into Power BI
CREATE OR REPLACE VIEW dw.v_review_sentiment AS
SELECT f.source_review_id,
       d.full_date AS review_date, d.year, d.quarter, d.month, d.month_name, d.year_month,
       p.product_id, p.category,
       s.sentiment_label AS sentiment, s.sentiment_value,
       f.sentiment_score,
       f.rating_key AS rating, r.rating_band,
       f.review_length,
       mo.model_id,
       f.processed_at, f.run_id
FROM dw.fact_review_sentiment f
JOIN dw.dim_date      d  ON d.date_key = f.date_key
JOIN dw.dim_product   p  ON p.product_key = f.product_key
JOIN dw.dim_sentiment s  ON s.sentiment_key = f.sentiment_key
JOIN dw.dim_model     mo ON mo.model_key = f.model_key
LEFT JOIN dw.dim_rating r ON r.rating_key = f.rating_key;

-- Sentiment by category and month (food reviews have no date -> 'Unknown')
CREATE OR REPLACE VIEW dw.v_sentiment_by_month AS
SELECT d.year_month, d.year, d.month, p.category, s.sentiment_label AS sentiment,
       COUNT(*)                                   AS review_count,
       ROUND(AVG(f.sentiment_score), 4)           AS avg_score,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY d.year_month, p.category), 2) AS pct_of_month
FROM dw.fact_review_sentiment f
JOIN dw.dim_date d      ON d.date_key = f.date_key
JOIN dw.dim_product p   ON p.product_key = f.product_key
JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key
GROUP BY d.year_month, d.year, d.month, p.category, s.sentiment_label;

-- Per-product scorecard: counts, shares and net sentiment (-1 .. +1)
CREATE OR REPLACE VIEW dw.v_product_sentiment AS
SELECT p.product_id, p.category,
       COUNT(*)                                            AS total_reviews,
       COUNT(*) FILTER (WHERE s.sentiment_label = 'POSITIVE') AS positive,
       COUNT(*) FILTER (WHERE s.sentiment_label = 'NEUTRAL')  AS neutral,
       COUNT(*) FILTER (WHERE s.sentiment_label = 'NEGATIVE') AS negative,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s.sentiment_label = 'NEGATIVE') / COUNT(*), 2) AS pct_negative,
       ROUND(AVG(s.sentiment_value)::NUMERIC, 4)           AS net_sentiment,
       ROUND(AVG(f.rating_key)::NUMERIC, 2)                AS avg_rating
FROM dw.fact_review_sentiment f
JOIN dw.dim_product p   ON p.product_key = f.product_key
JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key
GROUP BY p.product_id, p.category;

CREATE OR REPLACE VIEW dw.v_category_sentiment AS
SELECT p.category, s.sentiment_label AS sentiment,
       COUNT(*) AS review_count,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY p.category), 2) AS pct
FROM dw.fact_review_sentiment f
JOIN dw.dim_product p   ON p.product_key = f.product_key
JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key
GROUP BY p.category, s.sentiment_label;

-- Predicted sentiment vs. star-rating band (confusion-matrix input).
-- NFR-08: the rating band is a PROXY, not verified ground-truth sentiment.
CREATE OR REPLACE VIEW dw.v_model_vs_rating AS
SELECT mo.model_id, r.rating_band, s.sentiment_label AS predicted, COUNT(*) AS review_count
FROM dw.fact_review_sentiment f
JOIN dw.dim_rating r    ON r.rating_key = f.rating_key
JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key
JOIN dw.dim_model mo    ON mo.model_key = f.model_key
GROUP BY mo.model_id, r.rating_band, s.sentiment_label;

-- Pipeline health for the dashboard's operations page
DROP VIEW IF EXISTS dw.v_pipeline_runs;
CREATE VIEW dw.v_pipeline_runs AS
SELECT run_id, status, started_at, finished_at,
       EXTRACT(EPOCH FROM (finished_at - started_at))::INT AS duration_sec,
       rows_received, rows_invalid, rows_duplicate, rows_inserted,
       rows_enriched, rows_failed,
       ROUND(enrich_seconds, 1) AS enrich_seconds,
       ROUND((rows_enriched + rows_failed) / NULLIF(enrich_seconds, 0), 2) AS rows_per_sec,
       error_message
FROM processing_runs
ORDER BY started_at DESC;

-- Predicted sentiment vs. human labels (ground truth) for the labeled sample
CREATE OR REPLACE VIEW dw.v_model_vs_manual AS
SELECT e.model_id, m.label AS actual, e.sentiment AS predicted, COUNT(*) AS review_count
FROM manual_labels m
JOIN enriched_feedback e ON e.source_review_id = m.source_review_id
WHERE e.processing_status = 'success'
GROUP BY e.model_id, m.label, e.sentiment;
