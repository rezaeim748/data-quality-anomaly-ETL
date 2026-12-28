"""Statistical Process Control (SPC) & Data-Quality SLA anomaly detection."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import duckdb

from datapulse.config import (
    MAX_DUPLICATE_RATE_PCT,
    MAX_INVALID_RATE_PCT,
    Z_SCORE_CRITICAL,
    Z_SCORE_WARNING,
)


def detect_and_store_anomalies(
    conn: duckdb.DuckDBPyConnection,
    *,
    batch_name: str,
    bronze_rows: int,
    quarantined_rows: int,
    duplicate_rows: int,
) -> list[dict[str, Any]]:
    """Evaluate SQL Gold rolling SPC baselines & batch data-quality SLAs, idempotently storing alerts."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    triggered: list[dict[str, Any]] = []

    # 1. Data-Quality SLA alerts (invalid rate / duplicate rate)
    if bronze_rows > 0:
        invalid_pct = (quarantined_rows / bronze_rows) * 100.0
        dup_pct = (duplicate_rows / bronze_rows) * 100.0
        if invalid_pct > MAX_INVALID_RATE_PCT:
            triggered.append(
                {
                    "alert_id": f"DQ-INV-{batch_name}",
                    "created_at": now,
                    "batch_name": batch_name,
                    "category": "DATA_QUALITY",
                    "severity": "CRITICAL" if invalid_pct > MAX_INVALID_RATE_PCT * 1.5 else "WARNING",
                    "tool_id": None,
                    "metric_name": "invalid_row_rate_pct",
                    "observed_value": round(invalid_pct, 2),
                    "baseline_mean": MAX_INVALID_RATE_PCT,
                    "baseline_std": None,
                    "z_score": None,
                    "message": (
                        f"Batch '{batch_name}' quarantined {quarantined_rows}/{bronze_rows} rows "
                        f"({invalid_pct:.1f}% > {MAX_INVALID_RATE_PCT:.1f}% SLA)."
                    ),
                }
            )
        if dup_pct > MAX_DUPLICATE_RATE_PCT:
            triggered.append(
                {
                    "alert_id": f"DQ-DUP-{batch_name}",
                    "created_at": now,
                    "batch_name": batch_name,
                    "category": "DATA_QUALITY",
                    "severity": "WARNING",
                    "tool_id": None,
                    "metric_name": "duplicate_row_rate_pct",
                    "observed_value": round(dup_pct, 2),
                    "baseline_mean": MAX_DUPLICATE_RATE_PCT,
                    "baseline_std": None,
                    "z_score": None,
                    "message": (
                        f"Batch '{batch_name}' contained {duplicate_rows}/{bronze_rows} duplicate "
                        f"event_ids ({dup_pct:.1f}% > {MAX_DUPLICATE_RATE_PCT:.1f}% SLA)."
                    ),
                }
            )

    # 2. Process SPC alerts from Gold rolling 12-hour baselines (strictly excluding current hour)
    rows = conn.execute(
        """
        SELECT
            tool_id,
            event_hour,
            avg_temperature_c,
            rolling_temp_mean,
            rolling_temp_std,
            avg_yield_pct,
            rolling_yield_mean,
            rolling_yield_std,
            avg_defect_density,
            rolling_defect_mean,
            rolling_defect_std
        FROM gold_tool_hourly_kpis
        WHERE rolling_temp_std IS NOT NULL
          AND rolling_yield_std IS NOT NULL
          AND rolling_defect_std IS NOT NULL
        ORDER BY event_hour DESC
        """
    ).fetchall()

    metric_specs = [
        ("temperature_c", 2, 3, 4, "high"),   # thermal excursion
        ("yield_pct", 5, 6, 7, "low"),        # yield drop
        ("defect_density", 8, 9, 10, "high"), # defect spike
    ]

    for r in rows:
        tool_id = str(r[0])
        hour_str = str(r[1])[:13].replace(" ", "T")
        for m_name, v_idx, mean_idx, std_idx, direction in metric_specs:
            obs = float(r[v_idx])
            mean = float(r[mean_idx])
            std = float(r[std_idx])
            if std < 1e-6:
                continue
            z = (obs - mean) / std
            is_breach = (z >= Z_SCORE_WARNING) if direction == "high" else (z <= -Z_SCORE_WARNING)
            if not is_breach:
                continue
            severity = "CRITICAL" if abs(z) >= Z_SCORE_CRITICAL else "WARNING"
            alert_id = f"SPC-{tool_id}-{m_name}-{hour_str}"
            triggered.append(
                {
                    "alert_id": alert_id,
                    "created_at": now,
                    "batch_name": batch_name,
                    "category": "PROCESS_SPC",
                    "severity": severity,
                    "tool_id": tool_id,
                    "metric_name": m_name,
                    "observed_value": round(obs, 3),
                    "baseline_mean": round(mean, 3),
                    "baseline_std": round(std, 4),
                    "z_score": round(z, 2),
                    "message": (
                        f"{tool_id} @ {hour_str}: {m_name}={obs:.2f} deviated {z:+.1f}σ "
                        f"from trailing 12h mean {mean:.2f} (±{std:.2f})."
                    ),
                }
            )

    # Idempotent upsert into anomaly_alerts (re-running a batch never duplicates alerts)
    for a in triggered:
        conn.execute(
            """
            INSERT OR REPLACE INTO anomaly_alerts (
                alert_id, created_at, batch_name, category, severity,
                tool_id, metric_name, observed_value, baseline_mean,
                baseline_std, z_score, message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                a["alert_id"],
                a["created_at"],
                a["batch_name"],
                a["category"],
                a["severity"],
                a["tool_id"],
                a["metric_name"],
                a["observed_value"],
                a["baseline_mean"],
                a["baseline_std"],
                a["z_score"],
                a["message"],
            ],
        )

    return triggered
