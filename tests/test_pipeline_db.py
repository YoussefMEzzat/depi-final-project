"""End-to-end test against a real PostgreSQL (skipped unless TEST_POSTGRES_DB is set).
WARNING: drops and recreates the tables in that database."""
import os

import pytest

pytestmark = pytest.mark.skipif(not os.getenv("TEST_POSTGRES_DB"), reason="TEST_POSTGRES_DB not set")


@pytest.fixture()
def env(tmp_path, monkeypatch):
    from src import config
    monkeypatch.setitem(config.POSTGRES, "dbname", os.environ["TEST_POSTGRES_DB"])
    monkeypatch.setattr(config, "MAX_RETRIES", 2)
    from src.storage.db import connection
    with connection() as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dw CASCADE; DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    csv = tmp_path / "reviews.csv"
    csv.write_text(
        "id,source,item_id,review,rating,date,date_clean,origin_file,original_id\n"
        "p1,product,A,Great palette love it,5,2014-01-30,2014-01-30,f,p1\n"
        "p2,product,A,Awful. Waste of money,1,2014-01-31,2014-01-31,f,p2\n"
        "p3,product,B,It arrived on Tuesday,3,2014-02-02,2014-02-02,f,p3\n"
        "f1,food,C,good snack,4,unknown,,f,f1\n"
        "f2,food,C,BOOM crashes the model,2,unknown,,f,f2\n"
        "f2,food,C,duplicate id,2,unknown,,f,f2\n"
        ",food,C,missing id,2,unknown,,f,x\n", encoding="utf-8")
    return str(csv)


def _model():
    from src.inference.sentiment_model import SentimentModel
    from tests.conftest import fake_classifier
    return SentimentModel("fake/3-class", classifier=fake_classifier)


def _run(pipeline, run_id, csv):
    pipeline.start_run(run_id)
    ing = pipeline.ingest(run_id, csv)
    enr = pipeline.enrich(run_id, max_rows=0, model=_model())
    wh = pipeline.load_warehouse(run_id)
    pipeline.quality_gate_warehouse(run_id)
    pipeline.finish_run(run_id)
    return ing, enr, wh


def test_end_to_end_idempotent(env, monkeypatch):
    from src import config, pipeline
    from src.storage.db import connection
    monkeypatch.setattr(config, "MAX_INVALID_RATIO", 0.5)
    monkeypatch.setattr(config, "MAX_FAILED_RATIO", 0.5)
    pipeline.init_db()
    pipeline.init_db()  # schema init is idempotent

    ing, enr, wh = _run(pipeline, "run1", env)
    pipeline.quality_gate_ingestion("run1")
    pipeline.quality_gate_enrichment("run1")
    assert ing == {"received": 7, "invalid": 1, "duplicate": 1, "inserted": 5}
    assert enr == {"selected": 5, "enriched": 4, "failed": 0, "retry_later": 1}
    assert wh["fact_rows_total"] == 4

    # Re-run same file: nothing new stored; the crashed row is retried then marked failed
    ing2, enr2, wh2 = _run(pipeline, "run2", env)
    assert ing2 == {"received": 7, "invalid": 1, "duplicate": 6, "inserted": 0}
    assert enr2 == {"selected": 1, "enriched": 0, "failed": 1, "retry_later": 0}
    assert wh2["fact_rows_total"] == 4

    with connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT raw_rows, enriched, failed, pending, enriched_table_rows FROM v_source_reconciliation")
        assert cur.fetchone() == (5, 4, 1, 0, 4)
        cur.execute("SELECT sentiment FROM enriched_feedback WHERE source_review_id = 'f2'")
        assert cur.fetchone() is None                     # failed row never gets a label
        cur.execute("SELECT category, sentiment, review_count FROM dw.v_category_sentiment ORDER BY 1, 2")
        assert cur.fetchall() == [("food", "POSITIVE", 1), ("product", "NEGATIVE", 1),
                                  ("product", "NEUTRAL", 1), ("product", "POSITIVE", 1)]
        cur.execute("SELECT date_key FROM dw.fact_review_sentiment WHERE source_review_id = 'f1'")
        assert cur.fetchone() == (-1,)                    # food has no date -> unknown member
        cur.execute("SELECT SUM(diff) FROM v_run_reconciliation")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT COUNT(*) FROM processing_errors WHERE stage = 'inference'")
        assert cur.fetchone()[0] == 2                     # one per attempt

    ev = pipeline.evaluate_model("run2")["fake/3-class"]
    assert ev["n_reviews"] == 4 and ev["accuracy"] == 1.0  # keyword fake agrees with every rating band


def test_database_unavailable_fails_visibly(monkeypatch):
    """Scenario 'Database unavailable': the step raises (Airflow marks the task failed and retries)."""
    import psycopg2
    from src import config, pipeline
    monkeypatch.setitem(config.POSTGRES, "port", 1)
    with pytest.raises(psycopg2.OperationalError):
        pipeline.start_run("no-db")


def test_quality_gate_blocks_bad_file(env, monkeypatch):
    from src import config, pipeline
    pipeline.init_db()
    monkeypatch.setattr(config, "MAX_INVALID_RATIO", 0.05)   # 1 of 7 invalid = 14% -> gate fails
    pipeline.start_run("r")
    pipeline.ingest("r", env)
    with pytest.raises(pipeline.QualityGateError):
        pipeline.quality_gate_ingestion("r")
