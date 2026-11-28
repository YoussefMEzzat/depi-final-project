-- Analytical views for the dashboard (FR-3.2, FR-3.3)

CREATE OR REPLACE VIEW v_sentiment_by_product_date AS
SELECT product,
       category,
       review_date,
       sentiment,
       COUNT(*)              AS review_count,
       AVG(sentiment_score)  AS avg_score
FROM enriched_feedback
WHERE processing_status = 'success'
GROUP BY product, category, review_date, sentiment;

CREATE OR REPLACE VIEW v_sentiment_summary AS
SELECT sentiment,
       COUNT(*) AS review_count,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
FROM enriched_feedback
WHERE processing_status = 'success'
GROUP BY sentiment;

-- Ingestion reconciliation per run: received = invalid + duplicate + inserted
DROP VIEW IF EXISTS v_run_reconciliation;
CREATE VIEW v_run_reconciliation AS
SELECT run_id, status, started_at, finished_at,
       rows_received,
       rows_invalid + rows_duplicate + rows_inserted AS rows_accounted,
       rows_received - (rows_invalid + rows_duplicate + rows_inserted) AS diff,
       rows_enriched, rows_failed
FROM processing_runs;

-- Source-to-target reconciliation: every raw row is enriched, failed or pending
CREATE OR REPLACE VIEW v_source_reconciliation AS
SELECT COUNT(*)                                        AS raw_rows,
       COUNT(*) FILTER (WHERE status = 'enriched')     AS enriched,
       COUNT(*) FILTER (WHERE status = 'failed')       AS failed,
       COUNT(*) FILTER (WHERE status = 'pending')      AS pending,
       (SELECT COUNT(*) FROM enriched_feedback)        AS enriched_table_rows
FROM raw_feedback;
