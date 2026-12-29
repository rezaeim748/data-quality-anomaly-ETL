# DataPulse-ETL — Automated Data-Quality, Idempotent SQL ETL & SPC Anomaly-Alerting Pipeline

End-to-end **Bronze → Silver → Gold** data-engineering pipeline in **Python**, **DuckDB SQL**, **Pydantic v2**, and **FastAPI** modeled after semiconductor fab process telemetry (`LITHO-01`, `ETCH-02`, `CVD-03`, `CMP-04`).

Every incoming CSV batch passes through strict schema/domain validation with zero silent data loss (bad rows are routed to `quarantine_records` with field-level error reasons), idempotent vectorized SQL upserts, CTE + analytical window-function Gold marts, and **Statistical Process Control (SPC)** + **Data-Quality SLA** anomaly alerting—served with a live monitoring web dashboard.

---

## Architecture

```
Incoming Fab Telemetry CSV Batches (datapulse/generator.py)
          │
          ▼
Pydantic v2 Validation & Quarantine Gate (datapulse/validation.py)
  ├─ Valid rows     → deduplicated & bulk-upserted into silver_telemetry (PK: event_id)
  └─ Invalid rows   → quarantined into quarantine_records with exact field error + raw JSON
          │
          ▼
Idempotent DuckDB SQL Warehouse (datapulse/sql/01_schema.sql, 02_transform_gold.sql)
  ├─ bronze_raw_batches       (immutable raw audit log)
  ├─ silver_telemetry         (validated, deduplicated, typed records)
  ├─ gold_tool_hourly_kpis    (SQL CTEs + trailing 12-hour AVG/STDDEV_SAMP window baselines)
  └─ gold_daily_yield_summary (daily fab-line yield, lot count, defect density rollups)
          │
          ▼
SPC & Data-Quality Alert Engine (datapulse/anomalies.py)
  ├─ Process SPC Alerts       (trailing 12h Z-score ≥ 2.5σ WARNING / ≥ 3.5σ CRITICAL)
  └─ Data-Quality SLA Alerts  (invalid rate > 8% or duplicate rate > 5%)
          │
          ▼
FastAPI Orchestration & Live Monitoring UI (datapulse/api.py, port 8002)
  └─ Interactive dashboard: trigger normal/anomalous batches, verify idempotency live,
     inspect active SPC alerts, Gold SQL KPIs, and quarantined bad rows
```

---

## Measured End-to-End Pipeline Results (`python -m datapulse.cli --demo`)

Measured locally with DuckDB 2.0 + Pydantic v2 across 4 sequential batches (824 raw rows across 4 fab tools) followed by a full re-ingestion of Batch 4 to verify idempotency:

| Run | Batch | Bronze Rows | Valid (Silver) | Quarantined | Duplicates | Quality Score | Total Alerts | Duration (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | `fab_batch_01.csv` (baseline) | 200 | 192 | 4 | 4 | 96.0% | 2 | 306.2 |
| 2 | `fab_batch_02.csv` (baseline) | 200 | 192 | 4 | 4 | 96.0% | 3 | 363.0 |
| 3 | `fab_batch_03.csv` (SPC excursion) | 200 | 192 | 4 | 4 | 96.0% | **15** | 736.4 |
| 4 | `fab_batch_04.csv` (DQ SLA breach) | 224 | 192 | **20** | **12** | **85.7%** | **19** | 1,021.4 |
| 5 | `fab_batch_04.csv` (**Idempotency re-run**) | 224 | 192 | 20 | 12 | 85.7% | **19** *(+0)* | 868.6 |

**Verified invariants after 5 runs (including full batch re-run):**
- **Idempotency:** `idempotency_verified = true` — **768** Silver rows, **128** Gold hourly KPI rows, **32** Quarantine rows, and **19** Alerts (**6** CRITICAL) remained byte-for-byte identical after re-ingesting `fab_batch_04.csv`.
- **DuckDB Bulk Optimization:** Switching from row-by-row `executemany` (~6.7 s/batch) to atomic transactional multi-row SQL upserts cut batch runtime by **~10–20×** (`306–1,021 ms`).
- **SPC Detection:** Automatically flagged the injected `ETCH-02` chamber thermal excursion and `LITHO-01` yield drop using trailing 12-hour SQL window baselines (strictly excluding the current hour so anomalies cannot mask themselves).

---

## Honest Scope & Limitations

- **Synthetic telemetry generator:** Incoming CSV batches are deterministically generated (`datapulse/generator.py`) to simulate semiconductor tool telemetry, schema violations, duplicate keys, and SPC excursions. It is **not** connected to proprietary fab MES/equipment databases.
- **Single-node DuckDB:** Uses embedded DuckDB for zero-setup analytical SQL performance; production multi-writer workloads would swap the connection layer to PostgreSQL / Snowflake / BigQuery while preserving the exact same SQL CTE and validation structure.

---

## Quick Start

### 1. Local Python Setup

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate  |  Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

# Run automated pytest suite (validation, idempotency, SPC anomalies, FastAPI API)
pytest -v

# Run 4-batch CLI demo + idempotency check
python -m datapulse.cli --demo

# Launch live monitoring dashboard on http://127.0.0.1:8002
uvicorn datapulse.api:app --host 127.0.0.1 --port 8002
```

### 2. Docker Compose

```bash
docker compose up --build
```

Open `http://localhost:8002` for the interactive dashboard (`http://localhost:8002/docs` for Swagger API docs).
