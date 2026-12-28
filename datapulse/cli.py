"""CLI runner for DataPulse-ETL batch ingestion and multi-batch benchmark runs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from datapulse.config import DB_PATH, INCOMING_DIR
from datapulse.generator import generate_batch_csv
from datapulse.pipeline import DataPulseWarehouse


def run_demo_suite(db_path: Path = DB_PATH, incoming_dir: Path = INCOMING_DIR) -> dict:
    """Generate and ingest 4 realistic batches (2 clean baseline + 1 SPC anomaly + 1 quality spike),
    then re-run batch 4 to verify 100% idempotency."""
    wh = DataPulseWarehouse(db_path)
    batch_specs = [
        (0, False, False),
        (1, False, False),
        (2, True, False),   # thermal excursion on ETCH-02 & yield drop on LITHO-01
        (3, False, True),   # schema-validation & duplicate SLA breach
    ]
    run_summaries = []
    last_csv = None
    for idx, proc_anom, dq_spike in batch_specs:
        csv_path = generate_batch_csv(
            incoming_dir,
            batch_index=idx,
            inject_process_anomaly=proc_anom,
            inject_quality_spike=dq_spike,
        )
        last_csv = csv_path
        run_summaries.append(wh.ingest_csv_batch(csv_path))

    before_rerun = wh.get_overview()["counts"]
    assert last_csv is not None
    rerun_summary = wh.ingest_csv_batch(last_csv)
    after_rerun = wh.get_overview()["counts"]

    idempotency_verified = (
        before_rerun["silver_rows"] == after_rerun["silver_rows"]
        and before_rerun["gold_hourly_rows"] == after_rerun["gold_hourly_rows"]
        and before_rerun["quarantined_rows"] == after_rerun["quarantined_rows"]
        and before_rerun["total_alerts"] == after_rerun["total_alerts"]
    )

    return {
        "runs": run_summaries,
        "idempotency_rerun": rerun_summary,
        "idempotency_verified": idempotency_verified,
        "final_counts": after_rerun,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="DataPulse-ETL CLI")
    parser.add_argument("--demo", action="store_true", help="Run 4-batch demo + idempotency check")
    parser.add_argument("--ingest", type=Path, help="Ingest a specific CSV batch file")
    args = parser.parse_args()

    if args.ingest:
        wh = DataPulseWarehouse(DB_PATH)
        print(json.dumps(wh.ingest_csv_batch(args.ingest), indent=2))
    else:
        report = run_demo_suite(DB_PATH, INCOMING_DIR)
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
