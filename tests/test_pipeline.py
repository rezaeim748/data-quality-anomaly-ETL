"""Automated unit, idempotency, SPC anomaly, and API tests for DataPulse-ETL."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from datapulse import api as api_mod
from datapulse.cli import run_demo_suite
from datapulse.generator import generate_batch_csv
from datapulse.pipeline import DataPulseWarehouse
from datapulse.validation import validate_raw_row


def test_pydantic_validation_and_quarantine_reasons() -> None:
    good = {
        "event_id": "EVT-0001",
        "event_ts": "2026-12-20T01:00:00",
        "fab_line": "FAB-DD1",
        "tool_id": "LITHO-01",
        "lot_id": "LOT-001",
        "temperature_c": "22.4",
        "pressure_mbar": "1013.0",
        "defect_density": "0.40",
        "yield_pct": "96.5",
    }
    rec, err = validate_raw_row(good)
    assert err is None
    assert rec is not None and rec.tool_id == "LITHO-01"

    bad = dict(good, pressure_mbar="-5.0", yield_pct="120.0")
    rec_bad, err_bad = validate_raw_row(bad)
    assert rec_bad is None
    assert err_bad is not None
    assert "pressure_mbar" in err_bad and "yield_pct" in err_bad


def test_idempotent_reingestion_produces_zero_duplicates(tmp_path: Path) -> None:
    wh = DataPulseWarehouse(tmp_path / "test.duckdb")
    csv_path = generate_batch_csv(tmp_path / "incoming", batch_index=0)

    run1 = wh.ingest_csv_batch(csv_path)
    counts1 = wh.get_overview()["counts"]
    assert run1["quarantined_rows"] == 4
    assert run1["duplicate_rows"] == 4
    assert counts1["silver_rows"] == run1["valid_rows"]

    # Re-ingest identical batch file
    wh.ingest_csv_batch(csv_path)
    counts2 = wh.get_overview()["counts"]
    assert counts2["silver_rows"] == counts1["silver_rows"]
    assert counts2["gold_hourly_rows"] == counts1["gold_hourly_rows"]
    assert counts2["quarantined_rows"] == counts1["quarantined_rows"]
    assert counts2["total_alerts"] == counts1["total_alerts"]


def test_demo_suite_detects_spc_and_data_quality_anomalies(tmp_path: Path) -> None:
    report = run_demo_suite(tmp_path / "demo.duckdb", tmp_path / "incoming")
    assert report["idempotency_verified"] is True

    wh = DataPulseWarehouse(tmp_path / "demo.duckdb")
    alerts = wh.get_overview()["alerts"]
    categories = {a["category"] for a in alerts}
    tools = {a["tool_id"] for a in alerts if a["tool_id"]}
    assert "PROCESS_SPC" in categories
    assert "DATA_QUALITY" in categories
    assert "ETCH-02" in tools
    assert "LITHO-01" in tools


def test_fastapi_endpoints(tmp_path: Path) -> None:
    api_mod.warehouse = DataPulseWarehouse(tmp_path / "api.duckdb")
    api_mod.INCOMING_DIR = tmp_path / "incoming"
    api_mod._next_batch_idx = 0
    api_mod._latest_csv_path = None

    client = TestClient(api_mod.app)
    res_ov = client.get("/api/overview")
    assert res_ov.status_code == 200
    body = res_ov.json()
    assert body["counts"]["silver_rows"] > 0
    assert body["counts"]["quarantined_rows"] > 0
    assert body["counts"]["total_alerts"] > 0

    res_rerun = client.post("/api/rerun-latest")
    assert res_rerun.status_code == 200
    assert res_rerun.json()["idempotent"] is True

    res_health = client.get("/api/health")
    assert res_health.status_code == 200
    assert res_health.json()["status"] == "ok"
