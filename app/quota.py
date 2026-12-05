"""Spill-quota manager with restart residual reconciliation.

A fixed pool of bytes is shared by all jobs. A job must hold a lease for its
declared max_spill before DuckDB is allowed to write temp files. Leases are
only returned after the job's spill directory has been removed, so the quota
always reflects disk that is actually free again.

Restart handling (single instance): the in-memory lease table is empty after
a restart, but the shared spill disk may still hold directories left by the
previous process that could not be deleted (e.g. permission errors). The
residual reaper (see ``app.residuals``) inventories those directories and
registers them here:

* a residual whose file bytes can be counted is deducted from the available
  pool exactly like a lease would be, so new exports only ever receive the
  bytes that are genuinely free;
* a residual whose usage cannot be read (``bytes is None``) puts the manager
  in *grant-paused* state: ``acquire`` keeps waiters queued until the
  directory becomes inventoriable and is cleaned up;
* once a residual is removed from disk its bytes are returned to the pool
  and all waiters are woken.

Waiters are served in FIFO order: a queued job takes quota only when it is at
the head of the queue and its full request fits. That way a large request is
never starved by a stream of smaller ones, and the sum of concurrent leases
plus counted residuals can never exceed the configured total.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Optional


@dataclass
class Residual:
    """A leftover spill directory found on disk at (or after) startup."""

    name: str
    path: str
    bytes: Optional[int]  # summed regular-file bytes; None => usage unreadable
    state: str            # "counted" | "unreadable"
    error: Optional[str] = None
    cleanup_error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "path": self.path,
            "bytes": self.bytes,
            "state": self.state,
            "error": self.error,
            "cleanup_error": self.cleanup_error,
        }


class SpillQuotaManager:
    def __init__(self, total_bytes: int):
        if total_bytes <= 0:
            raise ValueError("total spill quota must be positive")
        self._total = total_bytes
        self._leases: dict[str, int] = {}
        self._residuals: dict[str, Residual] = {}
        self._wait_queue: list[str] = []
        self._cond = asyncio.Condition()

    @property
    def total(self) -> int:
        return self._total

    def leased_bytes(self) -> int:
        return sum(self._leases.values())

    def residual_bytes(self) -> int:
        return sum(r.bytes for r in self._residuals.values() if r.bytes is not None)

    def available(self) -> int:
        """Bytes not tied to running leases or counted residual directories."""
        return self._total - self.leased_bytes() - self.residual_bytes()

    def grant_paused(self) -> bool:
        """True while at least one residual's usage cannot be inventoried."""
        return any(r.bytes is None for r in self._residuals.values())

    def fits(self, amount: int) -> bool:
        """A request larger than the total pool can never be served."""
        return 0 < amount <= self._total

    async def acquire(self, job_id: str, amount: int) -> None:
        """Wait until `amount` bytes are free, then take the lease."""
        async with self._cond:
            if job_id in self._leases:  # idempotent re-entry
                return
            self._wait_queue.append(job_id)
            try:
                while True:
                    head = self._wait_queue[0] if self._wait_queue else None
                    if (
                        head == job_id
                        and not self.grant_paused()
                        and self.available() >= amount
                    ):
                        self._leases[job_id] = amount
                        self._wait_queue.pop(0)
                        return
                    await self._cond.wait()
            except BaseException:
                # Cancelled while waiting: leave the queue so the FIFO stays
                # consistent, and wake the next waiter.
                if job_id in self._wait_queue:
                    self._wait_queue.remove(job_id)
                self._cond.notify_all()
                raise

    async def release(self, job_id: str) -> None:
        async with self._cond:
            self._leases.pop(job_id, None)
            if job_id in self._wait_queue:
                self._wait_queue.remove(job_id)
            self._cond.notify_all()

    # ------------------------------------------------------- residual state

    async def register_residual(
        self,
        name: str,
        path: str,
        size: Optional[int],
        error: Optional[str] = None,
    ) -> None:
        """Register a leftover directory discovered on disk.

        `size` is the summed file bytes when inventory succeeded; pass
        ``None`` when the directory's usage could not be read, which pauses
        new quota grants until it is reconciled.
        """
        async with self._cond:
            if name in self._residuals:
                return
            state = "counted" if size is not None else "unreadable"
            self._residuals[name] = Residual(
                name=name, path=path, bytes=size, state=state, error=error
            )
            self._cond.notify_all()

    async def sync_residual_bytes(
        self, name: str, size: int, error: Optional[str] = None
    ) -> None:
        """Update the measured bytes of a residual that still exists."""
        async with self._cond:
            residual = self._residuals.get(name)
            if residual is None:
                return
            residual.bytes = max(0, size)
            residual.state = "counted"
            if error is not None:
                residual.error = error
            self._cond.notify_all()

    async def mark_residual_unreadable(self, name: str, error: str) -> None:
        async with self._cond:
            residual = self._residuals.get(name)
            if residual is None:
                return
            residual.bytes = None
            residual.state = "unreadable"
            residual.error = error
            self._cond.notify_all()

    async def set_residual_cleanup_error(self, name: str, error: str) -> None:
        async with self._cond:
            residual = self._residuals.get(name)
            if residual is not None:
                residual.cleanup_error = error

    async def remove_residual(self, name: str) -> None:
        """Drop a residual that has been deleted from disk; bytes return."""
        async with self._cond:
            self._residuals.pop(name, None)
            self._cond.notify_all()

    async def transition_lease_to_residual(
        self,
        job_id: str,
        path: str,
        size: Optional[int],
        error: Optional[str] = None,
    ) -> None:
        """Atomically end a job lease and book its undeletable dir as residual.

        Used when a running job's own spill cleanup fails: the declared lease
        amount is replaced by the directory's measured bytes (or an
        unreadable/paused marker) without a window where both count.
        """
        async with self._cond:
            self._leases.pop(job_id, None)
            if job_id in self._wait_queue:
                self._wait_queue.remove(job_id)
            if job_id not in self._residuals:
                state = "counted" if size is not None else "unreadable"
                self._residuals[job_id] = Residual(
                    name=job_id, path=path, bytes=size, state=state, error=error
                )
            self._cond.notify_all()

    async def residual_names(self) -> list[str]:
        async with self._cond:
            return sorted(self._residuals.keys())

    def snapshot(self) -> dict:
        """Full quota view: running leases and leftover-residual occupancy."""
        residuals = [self._residuals[name].to_dict() for name in sorted(self._residuals)]
        residual_bytes = sum(r["bytes"] or 0 for r in residuals)
        leased_bytes = self.leased_bytes()
        unreadable_dirs = [r["path"] for r in residuals if r["bytes"] is None]
        return {
            "total_bytes": self._total,
            "available_bytes": self._total - leased_bytes - residual_bytes,
            "leased_bytes": leased_bytes,
            "leases": [
                {"job_id": job_id, "bytes": amount}
                for job_id, amount in self._leases.items()
            ],
            "residual_bytes": residual_bytes,
            "residuals": residuals,
            "unreadable_dirs": unreadable_dirs,
            "grant_paused": bool(unreadable_dirs),
        }
