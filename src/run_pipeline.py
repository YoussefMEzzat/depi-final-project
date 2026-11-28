"""Run the full ETL once without Airflow (same steps as the DAG).

    python -m src.run_pipeline                       # CSV from INPUT_CSV_PATH, INFERENCE_MAX_ROWS rows
    python -m src.run_pipeline --csv data/x.csv --max-rows 500
"""
import argparse
import logging
from datetime import datetime, timezone

from src import config, pipeline


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", default=config.INPUT_CSV_PATH)
    ap.add_argument("--max-rows", type=int, default=config.INFERENCE_MAX_ROWS,
                    help="pending rows to enrich in this run (0 = all)")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_id = args.run_id or "manual__" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

    pipeline.init_db()
    pipeline.start_run(run_id)
    try:
        pipeline.ingest(run_id, args.csv)
        pipeline.quality_gate_ingestion(run_id)
        pipeline.enrich(run_id, max_rows=args.max_rows)
        pipeline.quality_gate_enrichment(run_id)
        pipeline.load_warehouse(run_id)
        pipeline.quality_gate_warehouse(run_id)
        pipeline.evaluate_model(run_id)
    except Exception as e:
        pipeline.finish_run(run_id, "failed", f"{type(e).__name__}: {e}")
        raise
    pipeline.finish_run(run_id, "success")
    logging.info("Run %s finished successfully", run_id)


if __name__ == "__main__":
    main()
