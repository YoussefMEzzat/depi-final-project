"""AI FOR FEEDBACK – scheduled ETL DAG (FR-4.1, FR-4.2).

init_schema -> start_run -> ingest_csv -> qg_ingestion -> enrich_sentiment
            -> qg_enrichment -> load_warehouse -> qg_warehouse -> evaluate_model -> finish_run

* Retries: every task retries (default 2x, 2 min apart); all steps are idempotent,
  so a retry never creates duplicate records.
* Quality gates stop the run if counts don't reconcile or too many rows fail.
* Any failure marks the run 'failed' in processing_runs (on_failure_callback).
* Each run enriches up to INFERENCE_MAX_ROWS pending reviews; later runs continue
  where the previous one stopped. Override per run with the "max_rows" param.
"""
import logging
import os
import sys
from datetime import datetime, timedelta

try:  # Airflow 3.x
    from airflow.sdk import Param, dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task
    from airflow.models.param import Param

# Make `src` importable: the project root is the parent of dags/ (or PROJECT_ROOT)
PROJECT_ROOT = os.getenv("PROJECT_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

log = logging.getLogger(__name__)


def _mark_run_failed(context):
    from src import pipeline
    ti = context["task_instance"]
    exc = context.get("exception")
    msg = f"task {ti.task_id} failed" + (f": {exc}" if exc else " (see the Airflow task log)")
    try:
        pipeline.finish_run(context["run_id"], "failed", msg)
    except Exception:  # DB may be the thing that is down; don't mask the original error
        log.exception("Could not mark run as failed")


default_args = {
    "owner": "ai-for-feedback",
    "retries": int(os.getenv("AIRFLOW_TASK_RETRIES", 2)),
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": _mark_run_failed,
}


@dag(
    dag_id="ai_for_feedback_etl",
    description="CSV reviews -> validation -> HF sentiment -> PostgreSQL -> star-schema warehouse",
    schedule=os.getenv("ETL_SCHEDULE", "@daily"),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,               # runs share the 'pending' queue; never overlap them
    default_args=default_args,
    params={
        "csv_path": Param(None, type=["null", "string"], description="override INPUT_CSV_PATH"),
        "max_rows": Param(None, type=["null", "integer"], minimum=0,
                          description="pending rows to enrich this run (0 = all)"),
    },
    tags=["depi", "etl", "sentiment", "warehouse"],
)
def ai_for_feedback_etl():

    @task
    def init_schema():
        from src import pipeline
        pipeline.init_db()

    @task
    def start_run(run_id=None):
        from src import pipeline
        pipeline.start_run(run_id)

    @task
    def ingest_csv(run_id=None, params=None):
        from src import pipeline
        return pipeline.ingest(run_id, params.get("csv_path"))

    @task
    def qg_ingestion(run_id=None):
        from src import pipeline
        return pipeline.quality_gate_ingestion(run_id)

    @task(execution_timeout=timedelta(hours=6))
    def enrich_sentiment(run_id=None, params=None):
        from src import pipeline
        return pipeline.enrich(run_id, max_rows=params.get("max_rows"))

    @task
    def qg_enrichment(run_id=None):
        from src import pipeline
        return pipeline.quality_gate_enrichment(run_id)

    @task
    def load_warehouse(run_id=None):
        from src import pipeline
        return pipeline.load_warehouse(run_id)

    @task
    def qg_warehouse(run_id=None):
        from src import pipeline
        return pipeline.quality_gate_warehouse(run_id)

    @task
    def evaluate_model(run_id=None):
        from src import pipeline
        return pipeline.evaluate_model(run_id)

    @task
    def finish_run(run_id=None):
        from src import pipeline
        pipeline.finish_run(run_id, "success")

    (init_schema() >> start_run() >> ingest_csv() >> qg_ingestion() >> enrich_sentiment()
     >> qg_enrichment() >> load_warehouse() >> qg_warehouse() >> evaluate_model()
     >> finish_run())


ai_for_feedback_etl()
