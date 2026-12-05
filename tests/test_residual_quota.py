"""Tests for restart residual accounting and permission-recovery queue
continuation.

Covers the fix for the bug where a restarted single-instance service reported
the whole spill pool as available while old DuckDB spill directories could
not be deleted:

* inventoriable leftovers are deducted from ``available_bytes`` and listed
  separately from running-job leases;
* directories whose usage cannot be read pause new quota grants
  (``grant_paused`` / ``unreadable_dirs``);
* FIFO waiters proceed, in order, once the reaper removes the residuals;
* after permissions are restored the background reaper cleans the dirs and
  queued jobs run without being resubmitted.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import os
import shutil
import sys
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.quota import SpillQuotaManager
from app.residuals import inventory_dir

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from gen_data import generate_day  # noqa: E402
import duckdb  # noqa: E402


# ----------------------------------------------------------------- helpers


def make_readonly_dir(path: Path, size_bytes: int, mode: int) -> Path:
    """Create a residual-style directory with one sparse file and given mode."""
    path.mkdir(parents=True, exist_ok=True)
    tmp = path / "duckdb_temp_sort_0.tmp"
    with open(tmp, "wb") as fh:
        fh.truncate(size_bytes)
    os.chmod(path, mode)
    return path


def restore_perms(path: Path) -> None:
    """Best-effort permission restoration so tmp trees can be removed."""
    if not path.exists() and not path.is_symlink():
        return
    for root, dirs, files in os.walk(path):
        try:
            os.chmod(root, 0o755)
        except OSError:
            pass
        for name in dirs + files:
            try:
                os.chmod(Path(root) / name, 0o755 if name in dirs else 0o644)
            except OSError:
                pass
    try:
        os.chmod(path, 0o755)
    except OSError:
        pass


@pytest.fixture(scope="module")
def tiny_dataset(tmp_path_factory) -> Path:
    data_dir = tmp_path_factory.mktemp("residual-data")
    con = duckdb.connect()
    generate_day(con, data_dir, dt.date(2026, 12, 1), 4_000)
    con.close()
    return data_dir


def build_client(data_dir: Path, spill_dir: Path, total_mb: int = 64,
                  reap_interval: float = 1.0):
    settings = Settings(
        data_dir=data_dir,
        spill_dir=spill_dir,
        total_spill_bytes=total_mb * 1024**2,
        memory_limit="256MB",       # tiny dataset: query does not spill hard
        duckdb_threads=2,
        max_result_rows=10_000,
        job_ttl_seconds=0,
        residual_reap_interval_seconds=reap_interval,
    )
    app = create_app(settings)
    return app, TestClient(app)


def wait_for(predicate, timeout: float = 25.0, interval: float = 0.4):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s; last={last!r}")


def submit_job(client: TestClient, max_spill: str, limit: int = 10) -> str:
    r = client.post(
        "/jobs",
        json={
            "date_from": "2026-12-01",
            "date_to": "2026-12-01",
            "max_spill": max_spill,
            "limit": limit,
        },
    )
    assert r.status_code == 202, r.text
    return r.json()["job_id"]


def wait_job(client: TestClient, job_id: str) -> dict:
    return wait_for(
        lambda: (
            b
            if (b := client.get(f"/jobs/{job_id}").json())["status"]
            in {"succeeded", "failed", "cancelled"}
            else None
        ),
        timeout=90,
    )


# ------------------------------------------------------- filesystem unit


def test_inventory_counts_bytes_and_flags_unreadable(tmp_path):
    readable = tmp_path / "readable"
    make_readonly_dir(readable, 12 * 1024 * 1024, 0o555)
    try:
        inv = inventory_dir(readable)
        assert inv.bytes == 12 * 1024 * 1024
        assert inv.error is None
    finally:
        restore_perms(readable)

    locked = tmp_path / "locked"
    make_readonly_dir(locked, 7 * 1024 * 1024, 0o000)
    try:
        inv = inventory_dir(locked)
        assert inv.bytes is None, "mode-000 tree must be un-inventoriable"
        assert "PermissionError" in (inv.error or "")
    finally:
        restore_perms(locked)


# ------------------------------------------------------- quota unit (FIFO)


def test_quota_snapshot_and_fifo_order_with_residuals():
    async def scenario():
        q = SpillQuotaManager(100 * 1024 * 1024)
        await q.register_residual("leftover", "/spill/leftover", 60 * 1024 * 1024)
        assert q.available() == 40 * 1024 * 1024
        assert q.grant_paused() is False

        granted: list[str] = []

        async def waiter(jid: str, amount: int, delay: float = 0.0):
            if delay:
                await asyncio.sleep(delay)
            await q.acquire(jid, amount)
            granted.append(jid)

        # A takes the only 40MB that remains after the 60MB residual.
        t_a = asyncio.create_task(waiter("A", 40 * 1024 * 1024))
        await asyncio.sleep(0.05)
        # B and C queue FIFO behind A; neither fits while A holds 40MB and
        # the 60MB residual is still deducted.
        t_b = asyncio.create_task(waiter("B", 30 * 1024 * 1024))
        t_c = asyncio.create_task(waiter("C", 30 * 1024 * 1024))
        await asyncio.sleep(0.2)
        assert granted == ["A"], granted
        snap = q.snapshot()
        assert snap["leased_bytes"] == 40 * 1024 * 1024
        assert snap["residual_bytes"] == 60 * 1024 * 1024
        assert [l["job_id"] for l in snap["leases"]] == ["A"]

        # Residual is removed by the reaper -> 60MB returns; B (head, 30MB)
        # and then C (30MB) are served in submission order.
        await q.remove_residual("leftover")
        await asyncio.wait_for(t_b, timeout=2)
        await asyncio.wait_for(t_c, timeout=2)
        await t_a
        assert granted == ["A", "B", "C"], granted

        # Unreadable residual pauses grants even when bytes would fit.
        await q.release("A")
        await q.release("B")
        await q.release("C")
        await q.register_residual("dark", "/spill/dark", None, "PermissionError")
        assert q.grant_paused() is True
        t_d = asyncio.create_task(waiter("D", 1))
        await asyncio.sleep(0.2)
        assert granted == ["A", "B", "C"], "no grant while usage unknown"
        await q.remove_residual("dark")
        await asyncio.wait_for(t_d, timeout=2)
        assert granted[-1] == "D"
        await q.release("D")

    asyncio.run(scenario())


def test_transition_lease_to_residual_is_atomic():
    async def scenario():
        q = SpillQuotaManager(128 * 1024 * 1024)
        await q.acquire("job-x", 64 * 1024 * 1024)
        snap = q.snapshot()
        assert snap["leased_bytes"] == 64 * 1024 * 1024
        assert snap["available_bytes"] == 64 * 1024 * 1024
        # Job cleanup fails: its 12MB leftover is booked as residual and the
        # declared lease is replaced (not double counted).
        await q.transition_lease_to_residual(
            "job-x", "/spill/job-x", 12 * 1024 * 1024, None
        )
        snap = q.snapshot()
        assert snap["leased_bytes"] == 0
        assert snap["residual_bytes"] == 12 * 1024 * 1024
        assert snap["available_bytes"] == 116 * 1024 * 1024
        assert [r["name"] for r in snap["residuals"]] == ["job-x"]

    asyncio.run(scenario())


# ------------------------------------------------------- end-to-end API


def test_counted_residual_deducted_and_small_job_runs_after_restart(
    tiny_dataset, tmp_path
):
    spill = tmp_path / "spill"
    stuck = make_readonly_dir(spill / "old-crashed-job", 8 * 1024 * 1024, 0o555)
    app, client = build_client(tiny_dataset, spill, total_mb=64)
    try:
        with client:
            q = client.get("/quota").json()
            assert q["total_bytes"] == 64 * 1024 * 1024
            assert q["residual_bytes"] == 8 * 1024 * 1024
            assert q["available_bytes"] == 56 * 1024 * 1024
            assert q["leased_bytes"] == 0
            assert q["leases"] == []
            assert q["grant_paused"] is False
            assert q["unreadable_dirs"] == []
            entry = q["residuals"][0]
            assert entry["name"] == "old-crashed-job"
            assert entry["bytes"] == 8 * 1024 * 1024
            assert entry["state"] == "counted"
            assert entry["cleanup_error"], "deletion of a 0555 dir must fail loudly"
            assert stuck.exists(), "stuck residual must still be on disk"

            # A 16MB export fits inside the 56MB that remains after deduction.
            job_id = submit_job(client, "16MB", limit=20)
            final = wait_job(client, job_id)
            assert final["status"] == "succeeded", final.get("error")
            assert final["row_count"] == 20
            rows = client.get(f"/jobs/{job_id}/result").json()["rows"]
            lat = [r["latency_ms"] for r in rows]
            assert lat == sorted(lat, reverse=True)

            q = client.get("/quota").json()
            assert q["leases"] == []
            # The stuck residual is still deducted until permissions recover.
            assert q["residual_bytes"] == 8 * 1024 * 1024
            assert q["available_bytes"] == 56 * 1024 * 1024

            # Permission recovery -> automatic reaper cleanup -> bytes return.
            restore_perms(stuck)
            q2 = wait_for(
                lambda: (
                    qq
                    if not (qq := client.get("/quota").json())["residuals"]
                    else None
                ),
                timeout=20,
            )
            assert q2["available_bytes"] == 64 * 1024 * 1024
            assert not stuck.exists()
    finally:
        restore_perms(spill)
        shutil.rmtree(spill, ignore_errors=True)


def test_unreadable_residual_pauses_queue_then_recovery_continues_fifo(
    tiny_dataset, tmp_path
):
    spill = tmp_path / "spill2"
    counted = make_readonly_dir(spill / "old-counted", 16 * 1024 * 1024, 0o555)
    locked = make_readonly_dir(spill / "old-locked", 4 * 1024 * 1024, 0o000)
    app, client = build_client(tiny_dataset, spill, total_mb=64, reap_interval=1.0)
    try:
        with client:
            q = client.get("/quota").json()
            assert q["grant_paused"] is True
            assert q["residual_bytes"] == 16 * 1024 * 1024  # only countable one
            assert q["available_bytes"] == 48 * 1024 * 1024
            assert len(q["unreadable_dirs"]) == 1
            assert q["unreadable_dirs"][0].endswith("old-locked")
            states = {r["name"]: r["state"] for r in q["residuals"]}
            assert states == {"old-counted": "counted", "old-locked": "unreadable"}

            # Two exports are submitted while grants are paused; neither runs.
            j1 = submit_job(client, "16MB", limit=10)
            j2 = submit_job(client, "16MB", limit=10)
            time.sleep(2.5)
            s1 = client.get(f"/jobs/{j1}").json()
            s2 = client.get(f"/jobs/{j2}").json()
            assert s1["status"] == "queued", s1
            assert s2["status"] == "queued", s2
            assert "paused" in s1["message"] and "old-locked" in s1["message"]

            # Permissions restored on the spill volume (ops chmod/chown).
            restore_perms(counted)
            restore_perms(locked)

            # Reaper automatically inventories+removes; pause clears.
            wait_for(
                lambda: (
                    qq
                    if not (qq := client.get("/quota").json())["grant_paused"]
                    and not qq["residuals"]
                    else None
                ),
                timeout=25,
            )
            q = client.get("/quota").json()
            assert q["available_bytes"] == 64 * 1024 * 1024
            assert not counted.exists() and not locked.exists()

            # The ORIGINAL jobs (same ids, no resubmission) now run to done.
            f1 = wait_job(client, j1)
            f2 = wait_job(client, j2)
            assert f1["status"] == "succeeded", f1.get("error")
            assert f2["status"] == "succeeded", f2.get("error")
            assert f1["row_count"] == 10 and f2["row_count"] == 10

            q = client.get("/quota").json()
            assert q["leases"] == [] and q["available_bytes"] == q["total_bytes"]
    finally:
        restore_perms(spill)
        shutil.rmtree(spill, ignore_errors=True)


def test_original_quota_contract_unchanged_on_clean_spill(tiny_dataset, tmp_path):
    spill = tmp_path / "clean-spill"
    app, client = build_client(tiny_dataset, spill, total_mb=32)
    try:
        with client:
            q = client.get("/quota").json()
            assert q["available_bytes"] == q["total_bytes"] == 32 * 1024 * 1024
            assert q["leases"] == [] and q["residuals"] == []
            assert q["grant_paused"] is False
            jid = submit_job(client, "16MB", limit=5)
            final = wait_job(client, jid)
            assert final["status"] == "succeeded", final.get("error")
            q = client.get("/quota").json()
            assert q["available_bytes"] == q["total_bytes"]
    finally:
        shutil.rmtree(spill, ignore_errors=True)
