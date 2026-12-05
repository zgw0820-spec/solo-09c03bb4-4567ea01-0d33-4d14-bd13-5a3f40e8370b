"""Inventory and background cleanup of leftover DuckDB spill directories.

At single-instance startup the quota manager has no leases (jobs live in
memory), but ``SPILL_DIR`` can still contain per-job directories from a
previous process that crashed or was restarted. Some of those directories may
be impossible to delete at first (read-only permissions, ownership mismatch).

This module does two things:

1. ``inventory_dir`` measures a residual tree by summing regular-file bytes.
   A tree that cannot be traversed completely (e.g. ``EACCES`` on a mode-000
   directory) is reported with ``bytes=None`` so the quota manager can pause
   new grants rather than guess.
2. ``ResidualReaper`` registers every startup leftover with the quota manager
   and periodically retries inventory + deletion. When permissions are
   restored the residuals are removed automatically, their bytes are returned
   to the pool, and FIFO-waiting jobs proceed without being resubmitted.

Only directories registered at startup (or handed over by a job whose own
cleanup failed) are ever touched; per-job directories created by live jobs
are never scanned for deletion here.
"""
from __future__ import annotations

import asyncio
import logging
import os
import shutil
from pathlib import Path
from typing import Optional

from .config import Settings
from .quota import SpillQuotaManager

logger = logging.getLogger("app.residuals")


class InventoryResult:
    __slots__ = ("bytes", "error")

    def __init__(self, size: Optional[int], error: Optional[str] = None) -> None:
        # `bytes is None` means "usage could not be read"; 0 is a valid
        # measured size for an empty directory.
        self.bytes = size
        self.error = error


def inventory_dir(path: Path) -> InventoryResult:
    """Sum apparent sizes (``st_size``) of all regular files under ``path``.

    Sparse files count their apparent byte length, which matches the quota
    accounting "按文件字节数扣减". Any traversal/stat failure makes the whole
    directory un-inventoriable (``bytes=None``): under-counting a stuck
    directory would risk overcommitting the shared disk.
    """
    total = 0
    walk_error: Optional[OSError] = None

    def _on_walk_error(exc: OSError) -> None:
        # os.walk ignores scandir/permission errors unless an onerror hook is
        # supplied; without this a mode-000 directory would look like an
        # empty (0-byte), fully inventoried tree.
        nonlocal walk_error
        if walk_error is None:
            walk_error = exc

    try:
        for dirpath, dirnames, filenames in os.walk(
            path, followlinks=False, onerror=_on_walk_error
        ):
            # Never follow symlinked sub-directories out of the spill tree.
            dirnames[:] = [
                d for d in dirnames if not (Path(dirpath) / d).is_symlink()
            ]
            for name in filenames:
                fp = Path(dirpath) / name
                try:
                    if fp.is_symlink():
                        continue
                    total += fp.stat().st_size
                except OSError as exc:
                    return InventoryResult(
                        None,
                        f"{type(exc).__name__}: {exc} (stat failed for {fp})",
                    )
    except OSError as exc:
        return InventoryResult(None, f"{type(exc).__name__}: {exc}")
    if walk_error is not None:
        return InventoryResult(
            None, f"{type(walk_error).__name__}: {walk_error}"
        )
    return InventoryResult(total)


def remove_dir(path: Path) -> tuple[bool, Optional[str]]:
    """Delete a residual tree. Returns ``(True, None)`` or ``(False, error)``.

    Unlike ``shutil.rmtree(..., ignore_errors=True)`` failures are reported so
    the quota layer can keep deducting the occupancy and the reaper can retry.
    """
    try:
        shutil.rmtree(path)
        return True, None
    except OSError as exc:
        return False, f"{type(exc).__name__}: {exc}"


def list_residual_candidates(spill_dir: Path) -> list[Path]:
    """List per-job directories left directly under the spill root."""
    if not spill_dir.is_dir():
        return []
    candidates: list[Path] = []
    for child in sorted(spill_dir.iterdir()):
        if child.is_dir() and not child.is_symlink():
            candidates.append(child)
    return candidates


class ResidualReaper:
    """Scans leftovers at startup and retries their cleanup forever."""

    def __init__(self, settings: Settings, quota: SpillQuotaManager) -> None:
        self.settings = settings
        self.spill_dir = settings.spill_dir
        self.interval_seconds = max(
            0.5, float(settings.residual_reap_interval_seconds)
        )
        self.quota = quota
        self._lock = asyncio.Lock()
        self._stop = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    async def startup_scan(self) -> None:
        """Inventory all pre-existing spill directories and book them."""
        self.spill_dir.mkdir(parents=True, exist_ok=True)
        candidates = await asyncio.to_thread(list_residual_candidates, self.spill_dir)
        for path in candidates:
            result = await asyncio.to_thread(inventory_dir, path)
            await self.quota.register_residual(
                name=path.name,
                path=str(path),
                size=result.bytes,
                error=result.error,
            )
            logger.info(
                "startup residual %s: bytes=%s error=%s",
                path,
                result.bytes,
                result.error,
            )
        # One immediate pass: normally-deletable crash leftovers are reclaimed
        # before the API starts serving; stuck ones stay booked and are
        # retried by the background loop.
        await self.reap_once()

    async def reap_once(self) -> dict:
        """Reconcile and try to remove every registered residual once."""
        async with self._lock:
            names = await self.quota.residual_names()
            reaped: list[str] = []
            for name in names:
                path = self.spill_dir / name
                if not path.exists() and not path.is_symlink():
                    await self.quota.remove_residual(name)
                    reaped.append(name)
                    continue

                result = await asyncio.to_thread(inventory_dir, path)
                if result.bytes is None:
                    await self.quota.mark_residual_unreadable(
                        name, result.error or "usage unreadable"
                    )
                else:
                    await self.quota.sync_residual_bytes(name, result.bytes)

                ok, error = await asyncio.to_thread(remove_dir, path)
                if ok:
                    await self.quota.remove_residual(name)
                    reaped.append(name)
                    logger.info("residual %s removed", path)
                    continue

                await self.quota.set_residual_cleanup_error(name, error or "remove failed")
                # rmtree may have deleted part of the tree before failing;
                # re-measure so the deduction tracks bytes still on disk.
                remaining = await asyncio.to_thread(inventory_dir, path)
                if remaining.bytes is None:
                    await self.quota.mark_residual_unreadable(
                        name, remaining.error or error or "usage unreadable"
                    )
                else:
                    await self.quota.sync_residual_bytes(name, remaining.bytes)
                logger.warning("residual %s still present: %s", path, error)

            return {"reaped": reaped, "remaining": await self.quota.residual_names()}

    async def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.interval_seconds)
            except asyncio.TimeoutError:
                pass
            if self._stop.is_set():
                break
            try:
                await self.reap_once()
            except Exception:  # noqa: BLE001 - a tick must never kill the loop
                logger.exception("residual reaper tick failed")

    def start_background(self) -> asyncio.Task:
        self._task = asyncio.create_task(
            self.run_forever(), name="residual-reaper"
        )
        return self._task

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
