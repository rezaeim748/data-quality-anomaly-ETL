"""Strict Pydantic v2 schema and domain validation for incoming telemetry rows."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, ValidationError, field_validator

ALLOWED_FAB_LINES = {"FAB-DD1", "FAB-DD2"}
ALLOWED_TOOLS = {"LITHO-01", "ETCH-02", "CVD-03", "CMP-04"}


class TelemetryRecord(BaseModel):
    event_id: str = Field(min_length=4, max_length=64)
    event_ts: datetime
    fab_line: str
    tool_id: str
    lot_id: str = Field(min_length=3, max_length=32)
    temperature_c: float = Field(ge=15.0, le=550.0)
    pressure_mbar: float = Field(gt=0.0, le=2000.0)
    defect_density: float = Field(ge=0.0, le=25.0)
    yield_pct: float = Field(ge=0.0, le=100.0)

    @field_validator("fab_line")
    @classmethod
    def check_fab_line(cls, v: str) -> str:
        val = v.strip().upper()
        if val not in ALLOWED_FAB_LINES:
            raise ValueError(f"Unknown fab_line '{v}' (expected {sorted(ALLOWED_FAB_LINES)})")
        return val

    @field_validator("tool_id")
    @classmethod
    def check_tool_id(cls, v: str) -> str:
        val = v.strip().upper()
        if val not in ALLOWED_TOOLS:
            raise ValueError(f"Unknown tool_id '{v}' (expected {sorted(ALLOWED_TOOLS)})")
        return val

    @field_validator("event_id", "lot_id")
    @classmethod
    def strip_non_empty(cls, v: str) -> str:
        val = v.strip()
        if not val:
            raise ValueError("Identifier must not be blank")
        return val


def validate_raw_row(raw: dict[str, Any]) -> tuple[TelemetryRecord | None, str | None]:
    """Validate one raw CSV/JSON dict; returns (record, None) or (None, concise_error)."""
    cleaned = {k: (v.strip() if isinstance(v, str) else v) for k, v in raw.items()}
    try:
        rec = TelemetryRecord.model_validate(cleaned)
        return rec, None
    except ValidationError as exc:
        parts = []
        for err in exc.errors():
            loc = ".".join(str(x) for x in err.get("loc", ()))
            msg = err.get("msg", "invalid value")
            parts.append(f"{loc}: {msg}" if loc else msg)
        return None, "; ".join(parts)
