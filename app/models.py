"""Pydantic schemas for the API."""
from __future__ import annotations

import datetime as dt
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator

from .config import parse_size


class JobStatus(str, Enum):
    QUEUED = "queued"        # waiting for spill quota
    RUNNING = "running"      # quota granted, DuckDB executing
    SUCCEEDED = "succeeded"
    FAILED = "failed"        # e.g. spill limit exceeded
    CANCELLED = "cancelled"


TERMINAL_STATES = {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED}


class JobSubmitRequest(BaseModel):
    date_from: dt.date = Field(..., description="first day to scan, inclusive (YYYY-MM-DD)")
    date_to: dt.date = Field(..., description="last day to scan, inclusive (YYYY-MM-DD)")
    max_spill: Any = Field(
        ...,
        description="per-job spill cap, bytes as int or a string like '200MB'. "
        "Must be within the configured total quota.",
    )
    limit: int = Field(1000, ge=1, description="max detail rows returned, latency desc")

    @field_validator("max_spill")
    @classmethod
    def _parse_spill(cls, v: Any) -> int:
        try:
            size = parse_size(v)
        except (ValueError, TypeError):
            raise ValueError(f"max_spill must be a byte count or size string, got {v!r}")
        if size <= 0:
            raise ValueError("max_spill must be positive")
        return size

    @field_validator("date_to")
    @classmethod
    def _check_range(cls, v: dt.date, info) -> dt.date:
        date_from = info.data.get("date_from")
        if date_from is not None and v < date_from:
            raise ValueError("date_to must be >= date_from")
        return v


class JobSubmitResponse(BaseModel):
    job_id: str
    status: JobStatus
    max_spill_bytes: int


class JobStatusResponse(BaseModel):
    job_id: str
    status: JobStatus
    progress: float = Field(..., ge=0.0, le=1.0)
    message: str = ""
    date_from: dt.date
    date_to: dt.date
    max_spill_bytes: int
    limit: int
    created_at: dt.datetime
    started_at: Optional[dt.datetime] = None
    finished_at: Optional[dt.datetime] = None
    error: Optional[str] = None
    row_count: Optional[int] = None


class JobResultResponse(BaseModel):
    job_id: str
    row_count: int
    rows: list[dict]


class QuotaLease(BaseModel):
    job_id: str
    bytes: int


class ResidualQuotaEntry(BaseModel):
    """A leftover spill directory from a previous (crashed/restarted) instance."""

    name: str
    path: str
    # Summed file bytes when inventory succeeded; None = usage unreadable.
    bytes: Optional[int] = None
    # "counted" (bytes deducted from available) or "unreadable" (grants paused).
    state: str
    error: Optional[str] = None
    cleanup_error: Optional[str] = None


class QuotaResponse(BaseModel):
    total_bytes: int
    available_bytes: int
    leased_bytes: int
    leases: list[QuotaLease]
    # Residual (restart leftover) occupancy, accounted separately from leases.
    residual_bytes: int = 0
    residuals: list[ResidualQuotaEntry] = []
    # Absolute paths of residual directories whose usage could not be read.
    unreadable_dirs: list[str] = []
    # True while an unreadable residual exists: new quota grants are paused.
    grant_paused: bool = False
    residual_reap_interval_seconds: float = 5.0
