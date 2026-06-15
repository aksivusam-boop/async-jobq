"""An asyncio job queue with a bounded worker pool, priorities and retries.

Design goals:

* **Bounded concurrency** — at most ``concurrency`` jobs run at once.
* **Priorities** — lower ``priority`` numbers run first; ties break by insertion
  order (FIFO), so scheduling is deterministic.
* **Retries with exponential backoff** — transient failures are retried up to
  ``max_retries`` times per job.
* **No lost work** — every job produces a :class:`JobResult`, success or failure.

This is intentionally LLM-free: it's a clean demonstration of async control flow,
backpressure and error handling.
"""
from __future__ import annotations

import asyncio
import itertools
from dataclasses import dataclass, field
from typing import Awaitable, Callable

JobFunc = Callable[..., Awaitable[object]]


@dataclass(frozen=True)
class Job:
    id: str
    func: JobFunc
    args: tuple = ()
    priority: int = 0      # lower runs first
    max_retries: int = 0


@dataclass
class JobResult:
    id: str
    value: object = None
    error: BaseException | None = None
    attempts: int = 0

    @property
    def ok(self) -> bool:
        return self.error is None


@dataclass
class AsyncJobQueue:
    concurrency: int = 4
    base_delay: float = 0.01  # seconds; backoff = base_delay * 2**(attempt-1)
    _pq: "asyncio.PriorityQueue" = field(default_factory=asyncio.PriorityQueue, init=False)
    _seq: "itertools.count" = field(default_factory=itertools.count, init=False)
    _results: dict[str, JobResult] = field(default_factory=dict, init=False)

    def add(self, job: Job) -> None:
        # (priority, insertion_order, job) — the seq guarantees FIFO tie-breaks
        # and avoids ever comparing Job instances.
        self._pq.put_nowait((job.priority, next(self._seq), job))

    async def _execute(self, job: Job) -> JobResult:
        attempt = 0
        while True:
            attempt += 1
            try:
                value = await job.func(*job.args)
                return JobResult(job.id, value=value, attempts=attempt)
            except Exception as exc:  # noqa: BLE001 - retry policy is the point
                if attempt > job.max_retries:
                    return JobResult(job.id, error=exc, attempts=attempt)
                await asyncio.sleep(self.base_delay * 2 ** (attempt - 1))

    async def _worker(self) -> None:
        while True:
            _, _, job = await self._pq.get()
            try:
                self._results[job.id] = await self._execute(job)
            finally:
                self._pq.task_done()

    async def run(self) -> dict[str, JobResult]:
        """Process all queued jobs and return ``{job_id: JobResult}``."""
        workers = [asyncio.create_task(self._worker()) for _ in range(self.concurrency)]
        await self._pq.join()
        for w in workers:
            w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        return dict(self._results)


async def run_jobs(jobs: list[Job], concurrency: int = 4, base_delay: float = 0.01) -> dict[str, JobResult]:
    """Convenience: queue ``jobs`` and run them to completion."""
    q = AsyncJobQueue(concurrency=concurrency, base_delay=base_delay)
    for job in jobs:
        q.add(job)
    return await q.run()
