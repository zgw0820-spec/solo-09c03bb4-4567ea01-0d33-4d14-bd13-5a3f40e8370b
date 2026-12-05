#!/usr/bin/env python3
"""Live end-to-end demo for the restart spill-quota fix.

Runs two real uvicorn processes (the same entrypoint the Docker image uses)
against throwaway spill directories with planted leftovers from a "previous
crashed instance", and drives the original HTTP API with plain requests:

Act 1 — restart with an *inventoriable but undeletable* residual directory
        (mode 0555, known file bytes).  /quota deducts those bytes; a small
        export whose request fits the remaining pool runs successfully.
        Permissions are then restored and the reaper removes the residual,
        returning its bytes.

Act 2 — restart with one counted residual AND one directory whose usage
        cannot be read (mode 000).  /quota lists residual occupancy and the
        unreadable directory separately and sets grant_paused=true.  Two
        exports submitted afterwards stay queued (same job ids).  After
        permissions are restored the background reaper cleans the dirs and
        the FIFO queue runs both jobs to completion without resubmission.

The script prints every request (as a copy-pasteable curl line) and the key
responses, and exits non-zero if any assertion fails.

Usage:
    python3 scripts/restart_recovery_demo.py [--workdir /tmp/gw-restart-demo]
    PYTHON=/path/to/venv/python ./scripts/demo_restart_recovery.sh
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

REPO_ROOT = Path(__file__).resolve().parent.parent
DATE_FROM = "2026-12-01"
DATE_TO = "2026-12-01"


# --------------------------------------------------------------------- utils


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def log(msg: str = "") -> None:
    print(msg, flush=True)


def section(title: str) -> None:
    log(f"\n\033[1m================ {title} ================\033[0m")


def curl_line(method: str, base: str, path: str, body: dict | None = None) -> None:
    url = base + path
    if body is None:
        log(f"$ curl -s -X {method} {url}")
    else:
        raw = json.dumps(body, separators=(",", ":"))
        log(
            f"$ curl -s -X {method} {url} "
            f"-H 'content-type: application/json' -d '{raw}'"
        )


def http_json(method: str, base: str, path: str, body: dict | None = None,
              timeout: float = 30.0) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    req = Request(base + path, data=data, method=method,
                  headers={"content-type": "application/json"})
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode() or "{}")


def wait_health(base: str, timeout: float = 40.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            status, body = http_json("GET", base, "/healthz", timeout=5)
            if status == 200 and body.get("status") == "ok":
                return
        except (URLError, OSError) as exc:
            last = exc
        time.sleep(0.3)
    raise RuntimeError(f"server did not become healthy: {last}")


def wait_job_terminal(base: str, job_id: str, timeout: float = 120.0) -> dict:
    deadline = time.monotonic() + timeout
    body: dict = {}
    while time.monotonic() < deadline:
        _, body = http_json("GET", base, f"/jobs/{job_id}")
        if body.get("status") in {"succeeded", "failed", "cancelled"}:
            return body
        time.sleep(0.25)
    raise AssertionError(f"job {job_id} did not finish; last={body}")


def wait_quota(base: str, predicate, timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    q: dict = {}
    while time.monotonic() < deadline:
        _, q = http_json("GET", base, "/quota")
        if predicate(q):
            return q
        time.sleep(0.4)
    raise AssertionError(f"quota condition not met; last={json.dumps(q)[:400]}")


def plant_residual(dir_path: Path, size_mib: int, mode: int) -> Path:
    """Create a fake DuckDB spill directory holding one sparse temp file."""
    dir_path.mkdir(parents=True, exist_ok=True)
    temp_file = dir_path / "duckdb_temp_sort_0.tmp"
    with open(temp_file, "wb") as fh:
        fh.truncate(size_mib * 1024 * 1024)
    os.chmod(dir_path, mode)
    return dir_path


def restore_perms(path: Path) -> None:
    """Simulate an ops permission recovery (chmod -R u+rwX)."""
    if not path.exists():
        return
    for root, dirs, files in os.walk(path):
        try:
            os.chmod(root, 0o755)
        except OSError:
            pass
        for name in dirs:
            try:
                os.chmod(Path(root) / name, 0o755)
            except OSError:
                pass
        for name in files:
            try:
                os.chmod(Path(root) / name, 0o644)
            except OSError:
                pass
    try:
        os.chmod(path, 0o755)
    except OSError:
        pass


def generate_dataset(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import datetime as dt  # noqa: E402
    try:
        import duckdb  # noqa: E402
        from gen_data import generate_day  # noqa: E402
    except ModuleNotFoundError as exc:
        raise SystemExit(
            f"demo needs the project dependencies ({exc.name} missing). "
            f"Install with: {sys.executable} -m pip install -r {REPO_ROOT}/requirements.txt "
            f"(or run the wrapper with PYTHON=/path/to/venv/bin/python)."
        ) from exc

    con = duckdb.connect()
    generate_day(con, data_dir, dt.date(2026, 12, 1), 8_000)
    con.close()


def start_server(work: Path, port: int, spill_dir: Path, data_dir: Path,
                 total_mb: int) -> tuple[subprocess.Popen, object]:
    log_path = work / f"uvicorn-{port}.log"
    log_fh = open(log_path, "wb")
    env = os.environ.copy()
    env.update(
        DATA_DIR=str(data_dir),
        SPILL_DIR=str(spill_dir),
        TOTAL_SPILL_LIMIT=f"{total_mb}MB",
        DUCKDB_MEMORY_LIMIT="256MB",   # tiny demo dataset; keep queries fast
        DUCKDB_THREADS="2",
        MAX_RESULT_ROWS="10000",
        JOB_TTL_SECONDS="0",
        RESIDUAL_REAP_INTERVAL_SECONDS="1",
        PYTHONPATH=str(REPO_ROOT) + (os.pathsep + env.get("PYTHONPATH", "")),
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(REPO_ROOT), env=env, stdout=log_fh, stderr=subprocess.STDOUT,
    )
    return proc, log_fh


def stop_server(proc: subprocess.Popen, log_fh, log_path: Path) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    try:
        log_fh.close()
    except Exception:
        pass
    if proc.returncode not in (0, -15, -9):
        log(f"  (server log tail {log_path}):")
        try:
            log(log_path.read_text(errors="replace")[-2000:])
        except OSError:
            pass


def submit(base: str, max_spill: str, limit: int = 20) -> str:
    body = {"date_from": DATE_FROM, "date_to": DATE_TO,
            "max_spill": max_spill, "limit": limit}
    curl_line("POST", base, "/jobs", body)
    status, resp = http_json("POST", base, "/jobs", body)
    log(f"  -> HTTP {status} {json.dumps(resp, ensure_ascii=False)}")
    assert status == 202, resp
    return resp["job_id"]


def show_quota(base: str) -> dict:
    curl_line("GET", base, "/quota")
    _, q = http_json("GET", base, "/quota")
    log(json.dumps(q, indent=2, ensure_ascii=False))
    return q


# --------------------------------------------------------------------- acts


def act_one(work: Path, data_dir: Path) -> None:
    section("ACT 1  restart with a countable-but-undeletable residual; small job runs")
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    spill = work / "act1" / "spill"
    residual = plant_residual(spill / "old-crashed-job-aaaa1111bbbb", 24, 0o555)
    log(f"planted residual (24 MiB, mode 0555, inventoriable but not removable): {residual}")

    proc, log_fh = start_server(work, port, spill, data_dir, total_mb=128)
    log_path = work / f"uvicorn-{port}.log"
    try:
        wait_health(base)
        log(f"server up at {base} (SPILL_DIR={spill}, TOTAL=128MB)")

        q = show_quota(base)
        assert q["total_bytes"] == 128 * 1024**2
        assert q["residual_bytes"] == 24 * 1024**2, q
        assert q["available_bytes"] == 104 * 1024**2, q
        assert q["leased_bytes"] == 0 and q["leases"] == []
        assert q["grant_paused"] is False and q["unreadable_dirs"] == []
        assert q["residuals"][0]["state"] == "counted"
        assert q["residuals"][0]["cleanup_error"], "deletion must have failed"

        job_id = submit(base, "32MB", limit=20)
        final = wait_job_terminal(base, job_id)
        log(f"job {job_id} final: status={final['status']} "
            f"row_count={final.get('row_count')} error={final.get('error')}")
        assert final["status"] == "succeeded", final.get("error")
        assert final["row_count"] == 20

        curl_line("GET", base, f"/jobs/{job_id}/result")
        _, result = http_json("GET", base, f"/jobs/{job_id}/result")
        log(f"  result row_count={result['row_count']}; top latency_ms="
            f"{[r['latency_ms'] for r in result['rows'][:5]]}")
        lat = [r["latency_ms"] for r in result["rows"]]
        assert lat == sorted(lat, reverse=True)

        q = show_quota(base)
        assert q["leases"] == []
        assert q["residual_bytes"] == 24 * 1024**2, "stuck residual stays deducted"
        assert q["available_bytes"] == 104 * 1024**2

        log("\n-- simulate permission recovery: chmod -R u+rwX on the spill dir --")
        restore_perms(residual)
        q = wait_quota(base, lambda q: q["residuals"] == [])
        assert q["available_bytes"] == 128 * 1024**2, q
        assert not residual.exists(), "reaper should have removed the residual"
        log(f"reaper removed the residual automatically; quota restored: "
            f"available={q['available_bytes']} bytes")
    finally:
        stop_server(proc, log_fh, log_path)
        restore_perms(residual)
        log(f"act1 server stopped; artifacts kept under {work / 'act1'}")


def act_two(work: Path, data_dir: Path) -> None:
    section("ACT 2  unreadable residual pauses grants; permission recovery resumes FIFO queue")
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    spill = work / "act2" / "spill"
    counted = plant_residual(spill / "old-crashed-counted-cccc2222dddd", 16, 0o555)
    locked = plant_residual(spill / "old-crashed-locked-eeee3333ffff", 8, 0o000)
    log(f"planted counted residual (16 MiB, mode 0555): {counted}")
    log(f"planted unreadable residual (8 MiB, mode 000):  {locked}")

    proc, log_fh = start_server(work, port, spill, data_dir, total_mb=128)
    log_path = work / f"uvicorn-{port}.log"
    try:
        wait_health(base)
        log(f"server up at {base} (SPILL_DIR={spill}, TOTAL=128MB, reap interval=1s)")

        q = show_quota(base)
        assert q["grant_paused"] is True, q
        assert q["residual_bytes"] == 16 * 1024**2, q  # locked bytes unknown
        assert q["available_bytes"] == 112 * 1024**2, q
        assert len(q["unreadable_dirs"]) == 1
        assert q["unreadable_dirs"][0] == str(locked), q["unreadable_dirs"]
        states = {r["name"]: r["state"] for r in q["residuals"]}
        assert states["old-crashed-counted-cccc2222dddd"] == "counted"
        assert states["old-crashed-locked-eeee3333ffff"] == "unreadable"

        # 72MB + 72MB > 128MB pool: after recovery they serialize in FIFO order.
        j1 = submit(base, "72MB", limit=10)
        j2 = submit(base, "72MB", limit=10)

        log("\npolling jobs while grants are paused (both must stay queued):")
        seen = []
        for _ in range(8):
            _, s1 = http_json("GET", base, f"/jobs/{j1}")
            _, s2 = http_json("GET", base, f"/jobs/{j2}")
            seen.append((s1["status"], s2["status"]))
            log(f"  J1={s1['status']:<8} J2={s2['status']:<8} "
                f"msg1={s1['message'][:90]}")
            time.sleep(0.3)
        assert all(a == "queued" and b == "queued" for a, b in seen), seen

        log("\n-- simulate permission recovery on BOTH residual directories --")
        log("$ chmod -R u+rwX <spill>/old-crashed-*   (or chown back to the service uid)")
        restore_perms(counted)
        restore_perms(locked)

        log("observing the original jobs through the FIFO queue (no resubmission)...")
        transition: list[tuple[float, str, str]] = []
        q = wait_quota(
            base,
            lambda q: (not q["grant_paused"] and q["residuals"] == []),
            timeout=30,
        )
        log(f"pause cleared; quota now: available={q['available_bytes']} "
            f"residuals={len(q['residuals'])}")

        f1, f2 = wait_job_terminal(base, j1), wait_job_terminal(base, j2)
        # Record a short transition sample for the transcript.
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            _, s1 = http_json("GET", base, f"/jobs/{j1}")
            _, s2 = http_json("GET", base, f"/jobs/{j2}")
            transition.append((round(time.monotonic(), 2), s1["status"], s2["status"]))
            time.sleep(0.1)
        log(f"J1 ({j1}) final: {f1['status']} rows={f1.get('row_count')} "
            f"started={f1.get('started_at')}")
        log(f"J2 ({j2}) final: {f2['status']} rows={f2.get('row_count')} "
            f"started={f2.get('started_at')}")
        assert f1["status"] == "succeeded", f1.get("error")
        assert f2["status"] == "succeeded", f2.get("error")
        assert f1["row_count"] == 10 and f2["row_count"] == 10
        # FIFO: J1 was granted before J2.
        assert f1["started_at"] <= f2["started_at"], (f1["started_at"], f2["started_at"])

        q = show_quota(base)
        assert q["leases"] == [] and q["available_bytes"] == q["total_bytes"]

        log("\nACT 2 OK: the two originally-submitted job ids ran after recovery;")
        log("          the queue never needed resubmission and FIFO order held.")
    finally:
        stop_server(proc, log_fh, log_path)
        restore_perms(counted)
        restore_perms(locked)
        log(f"act2 server stopped; artifacts kept under {work / 'act2'}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--workdir", default="/tmp/gw-restart-demo")
    args = ap.parse_args()

    work = Path(args.workdir)
    if work.exists():
        # Restore any stuck permissions from earlier runs before removing.
        for p in work.rglob("*"):
            try:
                if p.is_dir():
                    os.chmod(p, 0o755)
            except OSError:
                pass
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    data_dir = work / "data"

    section("Gateway spill quota: restart residual recovery demo")
    log(f"repo root : {REPO_ROOT}")
    log(f"work dir  : {work}")
    log(f"python    : {sys.executable}")
    generate_dataset(data_dir)
    log(f"generated tiny demo dataset at {data_dir}")

    try:
        act_one(work, data_dir)
        act_two(work, data_dir)
    except Exception as exc:  # noqa: BLE001
        log(f"\nDEMO FAILED: {type(exc).__name__}: {exc}")
        return 1

    section("ALL DEMO CHECKS PASSED")
    log("Verified:")
    log("  1. restart inventories leftovers; countable bytes are deducted from")
    log("     available quota and listed under 'residuals' (separate from 'leases');")
    log("  2. a small export fits the remaining pool and succeeds after restart;")
    log("  3. an unreadable residual sets grant_paused and names the directory in")
    log("     'unreadable_dirs'; submitted jobs stay queued;")
    log("  4. permission recovery makes the reaper remove residuals automatically,")
    log("     quota is restored, and the original FIFO queue runs to completion.")
    log(f"\nInspect planted artifacts / server logs under {work}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
