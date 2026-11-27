-- Cleaned reviews (output of the cleaning notebooks), input to the AI inference step.
-- Holds all 94,998 reviews: 50,000 food (no date in source) + 44,998 product.
CREATE TABLE IF NOT EXISTS clean_reviews (
    source_review_id TEXT PRIMARY KEY,
    source           TEXT NOT NULL CHECK (source IN ('food','product')),
    item_id          TEXT NOT NULL,
    review           TEXT NOT NULL,
    rating           SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    review_date_raw  TEXT,
    review_date      DATE,            -- NULL for food reviews (source date = 'unknown')
    origin_file      TEXT NOT NULL,
    original_id      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_clean_reviews_source ON clean_reviews (source);
CREATE INDEX IF NOT EXISTS idx_clean_reviews_item   ON clean_reviews (item_id);
CREATE INDEX IF NOT EXISTS idx_clean_reviews_date   ON clean_reviews (review_date);
