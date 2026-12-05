"""FastAPI surface for the slow-log query service."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .config import Settings, load_settings
from .jobs import Job, JobManager
from .models import (
    JobResultResponse,
    JobStatus,
    JobStatusResponse,
    JobSubmitRequest,
    JobSubmitResponse,
    QuotaResponse,
)
from .quota import SpillQuotaManager
from .residuals import ResidualReaper


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    quota = SpillQuotaManager(settings.total_spill_bytes)
    reaper = ResidualReaper(settings, quota)
    manager = JobManager(settings, quota)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Inventory leftover spill directories from the previous process and
        # book their bytes against the quota BEFORE accepting traffic.
        await reaper.startup_scan()
        reaper_task = reaper.start_background()

        async def reaper_expired():
            while True:
                await asyncio.sleep(60)
                await manager.reap_expired()

        reaper_ttl_task = asyncio.create_task(reaper_expired(), name="job-ttl-reaper")
        yield
        reaper_ttl_task.cancel()
        await reaper.stop()
        # Ask in-flight jobs to stop and wait for their spill cleanup.
        pending = []
        for job in manager.list_jobs():
            if not job.done:
                job.ctx.request_cancel()
                if job.task is not None:
                    job.task.cancel()
                    pending.append(job.task)
        if pending:
            await asyncio.wait(pending, timeout=15)
        if not reaper_task.done():
            reaper_task.cancel()

    app = FastAPI(
        title="Gateway slow-request log query",
        version="1.1.0",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.quota = quota
    app.state.manager = manager
    app.state.residual_reaper = reaper

    def get_job_or_404(job_id: str) -> Job:
        job = manager.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"unknown job {job_id!r}")
        return job

    def _status_payload(job: Job) -> dict:
        payload = job.to_status()
        if job.status == JobStatus.QUEUED:
            snapshot = quota.snapshot()
            if snapshot["grant_paused"]:
                payload["message"] = (
                    "queued: new quota grants paused because residual spill "
                    f"director{'y' if len(snapshot['unreadable_dirs']) == 1 else 'ies'} "
                    f"cannot be inventoried: {', '.join(snapshot['unreadable_dirs'])}; "
                    "the reaper retries automatically"
                )
            else:
                queue = [j.id for j in manager.list_jobs() if j.status == JobStatus.QUEUED]
                if job.id in queue:
                    position = queue.index(job.id) + 1
                    payload["message"] = (
                        f"waiting for spill quota (FIFO position {position}); "
                        f"available={snapshot['available_bytes']} bytes"
                    )
        return payload

    # ------------------------------------------------------------- routes

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.post("/jobs", response_model=JobSubmitResponse, status_code=202)
    async def submit_job(req: JobSubmitRequest) -> JobSubmitResponse:
        if not quota.fits(req.max_spill):
            raise HTTPException(
                status_code=422,
                detail=(
                    f"max_spill {req.max_spill} bytes exceeds the total spill "
                    f"quota of {quota.total} bytes; ask for less or split the "
                    f"date range"
                ),
            )
        job = manager.submit(
            date_from=req.date_from,
            date_to=req.date_to,
            max_spill_bytes=req.max_spill,
            limit=req.limit,
        )
        return JobSubmitResponse(
            job_id=job.id, status=job.status, max_spill_bytes=job.max_spill_bytes
        )

    @app.get("/jobs", response_model=list[JobStatusResponse])
    async def list_jobs() -> list[dict]:
        return [_status_payload(j) for j in manager.list_jobs()]

    @app.get("/jobs/{job_id}", response_model=JobStatusResponse)
    async def job_status(job_id: str) -> dict:
        job = get_job_or_404(job_id)
        return _status_payload(job)

    @app.get("/jobs/{job_id}/result", response_model=JobResultResponse)
    async def job_result(job_id: str) -> JobResultResponse:
        job = get_job_or_404(job_id)
        if job.status in (JobStatus.QUEUED, JobStatus.RUNNING):
            raise HTTPException(
                status_code=409,
                detail=f"job is {job.status.value}, result not ready",
            )
        if job.status != JobStatus.SUCCEEDED or job.rows is None:
            # Cancelled/failed jobs never expose detail rows.
            raise HTTPException(
                status_code=409,
                detail=f"job ended as {job.status.value}; no result rows available",
            )
        return JobResultResponse(
            job_id=job.id, row_count=len(job.rows), rows=job.rows
        )

    @app.post("/jobs/{job_id}/cancel", response_model=JobStatusResponse)
    async def cancel_job(job_id: str) -> dict:
        job = get_job_or_404(job_id)
        job = await manager.cancel(job_id)
        return _status_payload(job)

    @app.get("/quota", response_model=QuotaResponse)
    async def quota_status() -> dict:
        snapshot = quota.snapshot()
        snapshot["residual_reap_interval_seconds"] = settings.residual_reap_interval_seconds
        return snapshot

    return app


app = create_app()
