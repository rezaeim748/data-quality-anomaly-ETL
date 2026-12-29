"""Idempotent Bronze -> Silver -> Gold DuckDB ETL pipeline."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any
import uuid

import duckdb

from datapulse.anomalies import detect_and_store_anomalies
from datapulse.config import DB_PATH, SQL_DIR
from datapulse.validation import validate_raw_row


def _bulk_insert(conn: duckdb.DuckDBPyConnection, table: str, rows: list[tuple[Any, ...]], replace: bool = True) -> None:
    """Vectorized single-statement multi-row insert (100x+ faster than row-by-row executemany in DuckDB)."""
    if not rows:
        return
    n_cols = len(rows[0])
    row_ph = "(" + ", ".join(["?"] * n_cols) + ")"
    all_ph = ", ".join([row_ph] * len(rows))
    flat_params = [val for row in rows for val in row]
    verb = "INSERT OR REPLACE INTO" if replace else "INSERT INTO"
    conn.execute(f"{verb} {table} VALUES {all_ph}", flat_params)


class DataPulseWarehouse:
    def __init__(self, db_path: Path = DB_PATH) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _init_schema(self) -> None:
        schema_sql = (SQL_DIR / "01_schema.sql").read_text(encoding="utf-8")
        with self.connect() as conn:
            conn.execute(schema_sql)

    def ingest_csv_batch(self, csv_path: Path) -> dict[str, Any]:
        """Run one full idempotent Bronze -> Quarantine/Silver -> Gold -> SPC Alert cycle."""
        t0 = time.perf_counter()
        batch_name = csv_path.name
        run_id = f"RUN-{uuid.uuid4().hex[:8].upper()}"
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            raw_rows = list(csv.DictReader(fh))

        bronze_rows = len(raw_rows)
        seen_event_ids: set[str] = set()
        duplicate_rows = 0
        valid_records: list[tuple[Any, ...]] = []
        quarantine_rows: list[tuple[Any, ...]] = []
        bronze_records: list[tuple[Any, ...]] = []

        for row_num, raw in enumerate(raw_rows, start=1):
            payload_json = json.dumps(raw)
            bronze_records.append((batch_name, row_num, now, payload_json))

            rec, err = validate_raw_row(raw)
            if err is not None or rec is None:
                quarantine_rows.append(
                    (batch_name, row_num, str(raw.get("event_id", "")) or None, err or "validation_error", payload_json, now)
                )
                continue

            if rec.event_id in seen_event_ids:
                duplicate_rows += 1
                continue
            seen_event_ids.add(rec.event_id)

            ev_ts = rec.event_ts.replace(tzinfo=None)
            ev_hour = ev_ts.replace(minute=0, second=0, microsecond=0)
            valid_records.append(
                (
                    rec.event_id,
                    batch_name,
                    ev_ts,
                    ev_ts.date(),
                    ev_hour,
                    rec.fab_line,
                    rec.tool_id,
                    rec.lot_id,
                    rec.temperature_c,
                    rec.pressure_mbar,
                    rec.defect_density,
                    rec.yield_pct,
                    now,
                )
            )

        transform_sql = (SQL_DIR / "02_transform_gold.sql").read_text(encoding="utf-8")

        with self.connect() as conn:
            conn.begin()
            try:
                # 1. Idempotent Bronze persistence
                _bulk_insert(conn, "bronze_raw_batches", bronze_records, replace=True)

                # 2. Idempotent Quarantine persistence
                conn.execute("DELETE FROM quarantine_records WHERE batch_name = ?", [batch_name])
                _bulk_insert(conn, "quarantine_records", quarantine_rows, replace=False)

                # 3. Idempotent Silver upsert by primary key event_id
                _bulk_insert(conn, "silver_telemetry", valid_records, replace=True)

                # 4. Recompute Gold analytical marts via SQL CTEs + window functions
                conn.execute(transform_sql)

                # 5. Evaluate SPC & Data-Quality anomaly alerts
                alerts = detect_and_store_anomalies(
                    conn,
                    batch_name=batch_name,
                    bronze_rows=bronze_rows,
                    quarantined_rows=len(quarantine_rows),
                    duplicate_rows=duplicate_rows,
                )

                duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                quality_score = (
                    round((len(valid_records) / bronze_rows) * 100.0, 2) if bronze_rows > 0 else 100.0
                )

                summary = {
                    "run_id": run_id,
                    "batch_name": batch_name,
                    "started_at": now.isoformat(),
                    "duration_ms": duration_ms,
                    "bronze_rows": bronze_rows,
                    "valid_rows": len(valid_records),
                    "quarantined_rows": len(quarantine_rows),
                    "duplicate_rows": duplicate_rows,
                    "silver_upserted": len(valid_records),
                    "quality_score_pct": quality_score,
                    "alerts_triggered": len(alerts),
                    "status": "ALERT" if alerts else "OK",
                }

                conn.execute(
                    """
                    INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        summary["run_id"],
                        summary["batch_name"],
                        now,
                        summary["duration_ms"],
                        summary["bronze_rows"],
                        summary["valid_rows"],
                        summary["quarantined_rows"],
                        summary["duplicate_rows"],
                        summary["silver_upserted"],
                        summary["quality_score_pct"],
                        summary["alerts_triggered"],
                        summary["status"],
                    ],
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            return summary

    def get_overview(self) -> dict[str, Any]:
        with self.connect() as conn:
            bronze_cnt = int(conn.execute("SELECT COUNT(*) FROM bronze_raw_batches").fetchone()[0])
            silver_cnt = int(conn.execute("SELECT COUNT(*) FROM silver_telemetry").fetchone()[0])
            quarantine_cnt = int(conn.execute("SELECT COUNT(*) FROM quarantine_records").fetchone()[0])
            gold_cnt = int(conn.execute("SELECT COUNT(*) FROM gold_tool_hourly_kpis").fetchone()[0])
            alert_cnt = int(conn.execute("SELECT COUNT(*) FROM anomaly_alerts").fetchone()[0])
            crit_cnt = int(
                conn.execute("SELECT COUNT(*) FROM anomaly_alerts WHERE severity = 'CRITICAL'").fetchone()[0]
            )
            run_cnt = int(conn.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0])

            avg_q_row = conn.execute("SELECT AVG(quality_score_pct) FROM pipeline_runs").fetchone()
            avg_quality = round(float(avg_q_row[0]), 2) if avg_q_row and avg_q_row[0] is not None else 100.0

            runs = conn.execute(
                """
                SELECT run_id, batch_name, started_at, duration_ms, bronze_rows, valid_rows,
                       quarantined_rows, duplicate_rows, quality_score_pct, alerts_triggered, status
                FROM pipeline_runs
                ORDER BY started_at DESC
                LIMIT 20
                """
            ).fetchall()

            alerts = conn.execute(
                """
                SELECT alert_id, created_at, batch_name, category, severity, tool_id,
                       metric_name, observed_value, baseline_mean, z_score, message
                FROM anomaly_alerts
                ORDER BY CASE severity WHEN 'CRITICAL' THEN 0 ELSE 1 END, created_at DESC
                LIMIT 40
                """
            ).fetchall()

            quarantine = conn.execute(
                """
                SELECT batch_name, row_number, event_id, failure_reason, quarantined_at
                FROM quarantine_records
                ORDER BY quarantined_at DESC, row_number ASC
                LIMIT 30
                """
            ).fetchall()

            daily = conn.execute(
                """
                SELECT event_date, fab_line, total_events, distinct_lots,
                       avg_yield_pct, min_yield_pct, avg_defect_density, avg_temperature_c
                FROM gold_daily_yield_summary
                ORDER BY event_date ASC, fab_line ASC
                """
            ).fetchall()

            tool_kpis = conn.execute(
                """
                SELECT tool_id, fab_line,
                       COUNT(*)::INTEGER AS hours_tracked,
                       SUM(sample_count)::INTEGER AS total_samples,
                       ROUND(AVG(avg_yield_pct), 2) AS avg_yield_pct,
                       ROUND(AVG(avg_defect_density), 3) AS avg_defect_density,
                       ROUND(AVG(avg_temperature_c), 2) AS avg_temperature_c
                FROM gold_tool_hourly_kpis
                GROUP BY tool_id, fab_line
                ORDER BY tool_id
                """
            ).fetchall()

        return {
            "counts": {
                "pipeline_runs": run_cnt,
                "bronze_rows": bronze_cnt,
                "silver_rows": silver_cnt,
                "quarantined_rows": quarantine_cnt,
                "gold_hourly_rows": gold_cnt,
                "total_alerts": alert_cnt,
                "critical_alerts": crit_cnt,
                "avg_quality_score_pct": avg_quality,
            },
            "runs": [
                {
                    "run_id": r[0],
                    "batch_name": r[1],
                    "started_at": str(r[2]),
                    "duration_ms": r[3],
                    "bronze_rows": r[4],
                    "valid_rows": r[5],
                    "quarantined_rows": r[6],
                    "duplicate_rows": r[7],
                    "quality_score_pct": r[8],
                    "alerts_triggered": r[9],
                    "status": r[10],
                }
                for r in runs
            ],
            "alerts": [
                {
                    "alert_id": a[0],
                    "created_at": str(a[1]),
                    "batch_name": a[2],
                    "category": a[3],
                    "severity": a[4],
                    "tool_id": a[5],
                    "metric_name": a[6],
                    "observed_value": a[7],
                    "baseline_mean": a[8],
                    "z_score": a[9],
                    "message": a[10],
                }
                for a in alerts
            ],
            "quarantine": [
                {
                    "batch_name": q[0],
                    "row_number": q[1],
                    "event_id": q[2],
                    "failure_reason": q[3],
                    "quarantined_at": str(q[4]),
                }
                for q in quarantine
            ],
            "daily_summary": [
                {
                    "event_date": str(d[0]),
                    "fab_line": d[1],
                    "total_events": d[2],
                    "distinct_lots": d[3],
                    "avg_yield_pct": d[4],
                    "min_yield_pct": d[5],
                    "avg_defect_density": d[6],
                    "avg_temperature_c": d[7],
                }
                for d in daily
            ],
            "tool_kpis": [
                {
                    "tool_id": t[0],
                    "fab_line": t[1],
                    "hours_tracked": t[2],
                    "total_samples": t[3],
                    "avg_yield_pct": t[4],
                    "avg_defect_density": t[5],
                    "avg_temperature_c": t[6],
                }
                for t in tool_kpis
            ],
        }
