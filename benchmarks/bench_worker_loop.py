"""Micro-benchmark for the pool worker loop: submit and complete trivial ThreadPool tasks.

The task body does nothing, so the time is the pool's own per-task cost: ``add_task``,
the worker's dequeue, ``mark_task_started``/``mark_task_finished``, the completion
event, and the caller's ``wait``. Workers are kept alive between batches (a long
``WorkerCheckInterval``) so thread start-up is not in the timing.

Environment: ``NORNIR_BENCH_TASKS`` (default 2000), ``NORNIR_BENCH_WORKERS`` (default 4).
"""

from __future__ import annotations

import os

import pyperf

from nornir_pools.threadpool import ThreadPool


def _noop() -> None:
    """Task body with no work of its own."""


def main() -> None:
    """Time one batch of trivial tasks submitted to and drained from a ThreadPool."""
    num_tasks = int(os.environ.get("NORNIR_BENCH_TASKS", "2000"))
    num_workers = int(os.environ.get("NORNIR_BENCH_WORKERS", "4"))
    pool = ThreadPool("bench-worker-loop", num_workers=num_workers, WorkerCheckInterval=30.0)

    def batch() -> None:
        tasks = [pool.add_task("noop", _noop) for _ in range(num_tasks)]
        for t in tasks:
            t.wait()

    runner = pyperf.Runner()
    runner.bench_func(f"threadpool_submit_complete_{num_tasks}x{num_workers}", batch)


if __name__ == "__main__":
    main()
