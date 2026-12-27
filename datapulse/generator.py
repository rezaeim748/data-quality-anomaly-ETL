"""Deterministic semiconductor/industrial telemetry batch generator.

Produces multi-day CSV batches with realistic:
  - Normal process baselines per tool (LITHO-01, ETCH-02, CVD-03, CMP-04)
  - Real-world data-quality issues (duplicates, missing tool_id, negative pressure, >100% yield, bad timestamps)
  - Controlled process anomalies in later batches (thermal excursion on ETCH-02, yield drop on LITHO-01)
"""

from __future__ import annotations

import csv
from datetime import datetime, timedelta
from pathlib import Path
import random

TOOL_PROFILES = {
    "LITHO-01": {"fab": "FAB-DD1", "temp": 22.5, "temp_sd": 0.35, "press": 1013.0, "def_d": 0.42, "yld": 96.8},
    "ETCH-02":  {"fab": "FAB-DD1", "temp": 185.0, "temp_sd": 1.6, "press": 42.0,   "def_d": 0.65, "yld": 94.5},
    "CVD-03":   {"fab": "FAB-DD2", "temp": 340.0, "temp_sd": 2.1, "press": 18.5,   "def_d": 0.55, "yld": 95.4},
    "CMP-04":   {"fab": "FAB-DD2", "temp": 48.0,  "temp_sd": 0.8, "press": 990.0,  "def_d": 0.48, "yld": 96.1},
}

CSV_COLUMNS = [
    "event_id",
    "event_ts",
    "fab_line",
    "tool_id",
    "lot_id",
    "temperature_c",
    "pressure_mbar",
    "defect_density",
    "yield_pct",
]


def generate_batch_csv(
    out_dir: Path,
    batch_index: int,
    hours_per_batch: int = 8,
    samples_per_tool_hour: int = 6,
    inject_process_anomaly: bool = False,
    inject_quality_spike: bool = False,
) -> Path:
    """Generate one deterministic CSV batch file and return its path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(20261229 + batch_index * 97)
    base_time = datetime(2026, 12, 20, 0, 0, 0) + timedelta(hours=batch_index * hours_per_batch)
    batch_name = f"fab_batch_{batch_index + 1:02d}.csv"
    out_path = out_dir / batch_name

    rows: list[dict[str, str]] = []
    seq = 0
    for h in range(hours_per_batch):
        hour_ts = base_time + timedelta(hours=h)
        for tool_id, prof in TOOL_PROFILES.items():
            for s in range(samples_per_tool_hour):
                seq += 1
                ts = hour_ts + timedelta(minutes=s * 10)
                temp = rng.gauss(prof["temp"], prof["temp_sd"])
                press = rng.gauss(prof["press"], prof["press"] * 0.015)
                def_d = max(0.05, rng.gauss(prof["def_d"], 0.08))
                yld = min(99.8, max(70.0, rng.gauss(prof["yld"], 0.55)))

                # Inject realistic SPC excursions in the final 2 hours of anomalous batches
                if inject_process_anomaly and h >= hours_per_batch - 2:
                    if tool_id == "ETCH-02":
                        temp += 14.5  # ~9-sigma chamber thermal excursion
                        def_d += 1.4
                    elif tool_id == "LITHO-01":
                        yld -= 7.8    # ~12-sigma lithography yield drop
                        def_d += 1.1

                event_id = f"EVT-B{batch_index + 1:02d}-{seq:04d}"
                lot_id = f"LOT-{(batch_index * 10 + (h // 2) + 1):04d}"
                rows.append(
                    {
                        "event_id": event_id,
                        "event_ts": ts.isoformat(),
                        "fab_line": prof["fab"],
                        "tool_id": tool_id,
                        "lot_id": lot_id,
                        "temperature_c": f"{temp:.2f}",
                        "pressure_mbar": f"{press:.2f}",
                        "defect_density": f"{def_d:.3f}",
                        "yield_pct": f"{yld:.2f}",
                    }
                )

    # Inject deterministic data-quality issues (duplicates & malformed rows)
    n_dups = 12 if inject_quality_spike else 4
    for d in range(n_dups):
        rows.append(dict(rows[d * 5]))

    bad_rows = [
        {
            "event_id": f"EVT-B{batch_index + 1:02d}-BAD1",
            "event_ts": (base_time + timedelta(minutes=15)).isoformat(),
            "fab_line": "FAB-DD1",
            "tool_id": "",  # missing tool_id
            "lot_id": "LOT-9001",
            "temperature_c": "184.2",
            "pressure_mbar": "41.8",
            "defect_density": "0.60",
            "yield_pct": "94.1",
        },
        {
            "event_id": f"EVT-B{batch_index + 1:02d}-BAD2",
            "event_ts": (base_time + timedelta(minutes=30)).isoformat(),
            "fab_line": "FAB-DD2",
            "tool_id": "CVD-03",
            "lot_id": "LOT-9002",
            "temperature_c": "338.0",
            "pressure_mbar": "-12.5",  # impossible negative pressure
            "defect_density": "0.52",
            "yield_pct": "95.0",
        },
        {
            "event_id": f"EVT-B{batch_index + 1:02d}-BAD3",
            "event_ts": (base_time + timedelta(minutes=45)).isoformat(),
            "fab_line": "FAB-DD1",
            "tool_id": "LITHO-01",
            "lot_id": "LOT-9003",
            "temperature_c": "22.6",
            "pressure_mbar": "1012.4",
            "defect_density": "0.40",
            "yield_pct": "114.5",  # > 100% invalid yield
        },
        {
            "event_id": f"EVT-B{batch_index + 1:02d}-BAD4",
            "event_ts": "not-a-timestamp",  # malformed timestamp
            "fab_line": "FAB-DD2",
            "tool_id": "CMP-04",
            "lot_id": "LOT-9004",
            "temperature_c": "47.9",
            "pressure_mbar": "988.0",
            "defect_density": "0.45",
            "yield_pct": "96.2",
        },
    ]
    rows.extend(bad_rows)

    if inject_quality_spike:
        for k in range(16):
            rows.append(
                {
                    "event_id": f"EVT-B{batch_index + 1:02d}-SPIKE{k:02d}",
                    "event_ts": (base_time + timedelta(minutes=5 + k)).isoformat(),
                    "fab_line": "FAB-UNKNOWN",
                    "tool_id": "ETCH-02",
                    "lot_id": "LOT-9999",
                    "temperature_c": "999.9",
                    "pressure_mbar": "42.0",
                    "defect_density": "0.5",
                    "yield_pct": "95.0",
                }
            )

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    return out_path
