"""FastAPI status, orchestration, and anomaly-monitoring API for DataPulse-ETL."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from datapulse.config import DB_PATH, INCOMING_DIR
from datapulse.generator import generate_batch_csv
from datapulse.pipeline import DataPulseWarehouse

STATIC_DIR = Path(__file__).resolve().parent / "static"

app = FastAPI(
    title="DataPulse-ETL — Automated Data-Quality & SPC Anomaly Pipeline",
    version="1.0.0",
    description="Bronze -> Silver -> Gold DuckDB ETL pipeline with Pydantic quarantine, idempotent SQL window transforms, and SPC alerting.",
)

warehouse = DataPulseWarehouse(DB_PATH)
_next_batch_idx = 0
_latest_csv_path: Path | None = None


def _ensure_seeded() -> None:
    global _next_batch_idx, _latest_csv_path
    counts = warehouse.get_overview()["counts"]
    if counts["pipeline_runs"] == 0:
        for idx, (proc_anom, dq_spike) in enumerate([(False, False), (False, False), (True, False)]):
            csv_path = generate_batch_csv(
                INCOMING_DIR,
                batch_index=idx,
                inject_process_anomaly=proc_anom,
                inject_quality_spike=dq_spike,
            )
            warehouse.ingest_csv_batch(csv_path)
            _latest_csv_path = csv_path
            _next_batch_idx = idx + 1


@app.get("/")
def index() -> FileResponse:
    _ensure_seeded()
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health() -> dict[str, Any]:
    counts = warehouse.get_overview()["counts"]
    return {
        "status": "ok",
        "database": str(warehouse.db_path.name),
        "pipeline_runs": counts["pipeline_runs"],
        "silver_rows": counts["silver_rows"],
        "active_alerts": counts["total_alerts"],
    }


@app.get("/api/overview")
def overview() -> dict[str, Any]:
    _ensure_seeded()
    return warehouse.get_overview()


@app.post("/api/run-next-batch")
def run_next_batch(inject_anomaly: bool = False, inject_quality_spike: bool = False) -> dict[str, Any]:
    global _next_batch_idx, _latest_csv_path
    csv_path = generate_batch_csv(
        INCOMING_DIR,
        batch_index=_next_batch_idx,
        inject_process_anomaly=inject_anomaly,
        inject_quality_spike=inject_quality_spike,
    )
    _next_batch_idx += 1
    _latest_csv_path = csv_path
    summary = warehouse.ingest_csv_batch(csv_path)
    return {"run": summary, "overview": warehouse.get_overview()}


@app.post("/api/rerun-latest")
def rerun_latest() -> dict[str, Any]:
    global _latest_csv_path
    if _latest_csv_path is None or not _latest_csv_path.exists():
        existing = sorted(INCOMING_DIR.glob("fab_batch_*.csv"))
        if not existing:
            raise HTTPException(status_code=404, detail="No batch files available to re-run.")
        _latest_csv_path = existing[-1]
    before = warehouse.get_overview()["counts"]
    summary = warehouse.ingest_csv_batch(_latest_csv_path)
    after = warehouse.get_overview()["counts"]
    return {
        "run": summary,
        "idempotent": (
            before["silver_rows"] == after["silver_rows"]
            and before["gold_hourly_rows"] == after["gold_hourly_rows"]
            and before["total_alerts"] == after["total_alerts"]
        ),
        "overview": warehouse.get_overview(),
    }
