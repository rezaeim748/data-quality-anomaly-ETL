"""Configuration paths and thresholds for DataPulse-ETL."""

from __future__ import annotations

import os
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATAPULSE_DATA_DIR", str(ROOT_DIR / "data")))
INCOMING_DIR = DATA_DIR / "incoming"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
DB_PATH = Path(os.getenv("DATAPULSE_DB_PATH", str(WAREHOUSE_DIR / "datapulse.duckdb")))
SQL_DIR = Path(__file__).resolve().parent / "sql"

# SPC & Data-Quality Alert Thresholds
Z_SCORE_WARNING = float(os.getenv("DATAPULSE_Z_WARNING", "2.5"))
Z_SCORE_CRITICAL = float(os.getenv("DATAPULSE_Z_CRITICAL", "3.5"))
MAX_INVALID_RATE_PCT = float(os.getenv("DATAPULSE_MAX_INVALID_PCT", "8.0"))
MAX_DUPLICATE_RATE_PCT = float(os.getenv("DATAPULSE_MAX_DUPLICATE_PCT", "5.0"))
