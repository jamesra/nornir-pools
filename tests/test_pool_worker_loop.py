"""The queue-polling worker loop shared by ``ThreadPool`` and ``ProcessPool``.

Both pools run tasks on ``threading.Thread`` workers that take entries from the pool's
queue, bracket each run with ``mark_task_started``/``mark_task_finished``, set the task's
``completed`` event, call ``task_done`` and retire themselves onto ``deadthreadqueue``
after ``queue_wait_time`` seconds without work. Only running the entry differs: the
thread pool calls a Python function, the process pool runs a shell command.

These tests pin that contract on the workers directly, without a pool, so a change to the
loop that moves a step (for example setting ``completed`` before ``mark_task_finished``,
which would let ``wait()`` return while ``active_tasks`` still counts the task) fails
here rather than as a rare race in a pipeline.
"""
from __future__ import annotations

import io
import queue
import subprocess
import threading
from typing import Any
from unittest import mock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from nornir_pools import processpool, threadpool

_IDLE_SECONDS = 0.05
_RETIRE_TIMEOUT = 10.0

#: Not a shell command string: the process worker must reject it without launching anything.
_NOT_A_COMMAND: Any = 12345


class _RecordingPool:
    """Stands in for a pool: records the bracketing calls a worker makes around a task."""

    events: list[tuple[str, Any]]
    entry: Any

    def __init__(self) -> None:
        self.events = []
        self.entry = None

    def mark_task_started(self) -> None:
        """Record the start and whether the task had already completed (it must not)."""
        self.events.append(("started", self.entry.completed.is_set()))

    def mark_task_finished(self) -> None:
        """Record the finish and whether ``completed`` was already set (it must not be)."""
        self.events.append(("finished", self.entry.completed.is_set()))


def _make_worker(module, tasks: queue.Queue, pool=None, shutdown: threading.Event | None = None,
                 wait: float | None = _IDLE_SECONDS, **kwargs):
    """Start one worker of ``module`` (threadpool or processpool) on ``tasks``."""
    dead: queue.Queue = queue.Queue()
    event = shutdown if shutdown is not None else threading.Event()
    worker = module.Worker(tasks, dead, event, wait, pool=pool, **kwargs)
    return worker, dead


def _retire(worker: threading.Thread, dead: queue.Queue) -> None:
    """Wait for an idle worker to put itself on the dead-thread queue and exit."""
    assert dead.get(timeout=_RETIRE_TIMEOUT) is worker
    worker.join(_RETIRE_TIMEOUT)
    assert not worker.is_alive()


@pytest.mark.parametrize("module", [threadpool, processpool], ids=["thread", "process"])
class TestSharedLoop:
    """Loop behavior both workers must keep."""

    def test_worker_is_a_started_daemon_that_knows_its_pool(self, module):
        """``called_from_pool_worker`` reads ``.pool`` off the current thread."""
        pool = _RecordingPool()
        worker, dead = _make_worker(module, queue.Queue(), pool=pool)
        assert worker.daemon
        assert worker.pool is pool
        assert worker.is_alive() or not dead.empty()
        _retire(worker, dead)

    def test_idle_worker_retires_onto_the_dead_thread_queue(self, module):
        """No work for ``queue_wait_time`` seconds: the worker reports itself dead and exits."""
        worker, dead = _make_worker(module, queue.Queue())
        _retire(worker, dead)

    def test_idle_worker_retires_the_same_way_during_shutdown(self, module):
        """A set shutdown event changes nothing about how an idle worker retires."""
        shutdown = threading.Event()
        shutdown.set()
        worker, dead = _make_worker(module, queue.Queue(), shutdown=shutdown)
        _retire(worker, dead)

    def test_finish_is_marked_before_completion_is_signalled(self, module):
        """``wait()`` returning must mean the pool no longer counts the task as active."""
        tasks: queue.Queue = queue.Queue()
        pool = _RecordingPool()
        if module is threadpool:
            entry = threadpool.ThreadTask("ordered", lambda: 7)
        else:
            entry = processpool.ImmediateProcessTask("ordered", "echo ordered", shell=True)
        pool.entry = entry
        tasks.put(entry)
        worker, dead = _make_worker(module, tasks, pool=pool)
        assert entry.completed.wait(_RETIRE_TIMEOUT)
        tasks.join()
        _retire(worker, dead)
        assert pool.events == [("started", False), ("finished", False)]

    def test_a_failing_task_is_still_bracketed_and_the_worker_carries_on(self, module):
        """A failure is stored on the task; the worker runs the next entry."""
        tasks: queue.Queue = queue.Queue()
        pool = _RecordingPool()
        if module is threadpool:
            def boom():
                raise ValueError("boom")
            bad = threadpool.ThreadTask("bad", boom)
            good = threadpool.ThreadTask("good", lambda: "ok")
        else:
            bad = processpool.ImmediateProcessTask("bad", _NOT_A_COMMAND)
            good = processpool.ImmediateProcessTask("good", "echo ok", shell=True)
        pool.entry = bad
        tasks.put(bad)
        tasks.put(good)
        with mock.patch("sys.stderr", new=io.StringIO()), \
                mock.patch.object(processpool.nornir_pools, "_PrintProgressUpdate"):
            worker, dead = _make_worker(module, tasks, pool=pool)
            assert good.completed.wait(_RETIRE_TIMEOUT)
            tasks.join()
            _retire(worker, dead)
        assert bad.completed.is_set()
        assert bad.exception is not None
        assert good.exception is None
        assert pool.events[:2] == [("started", False), ("finished", False)]
        assert len(pool.events) == 4


class TestThreadWorker:
    """What only the thread pool's worker does."""

    def test_default_queue_wait_time_is_five_seconds(self):
        """``None`` means the historical five-second idle timeout."""
        tasks: queue.Queue = queue.Queue()
        shutdown = threading.Event()
        worker, _dead = _make_worker(threadpool, tasks, shutdown=shutdown, wait=None)
        try:
            assert worker.queue_wait_time == 5
        finally:
            # Wake it with a no-op task so the test does not leave a thread for 5 s.
            tasks.put(threadpool.ThreadTask("noop", lambda: None))

    def test_task_runs_under_its_own_name_and_the_worker_name_returns(self):
        """Logging inside a task shows the task's name; the worker keeps its own afterwards."""
        tasks: queue.Queue = queue.Queue()
        seen: list[str] = []
        entry = threadpool.ThreadTask("named-task", lambda: seen.append(threading.current_thread().name))
        tasks.put(entry)
        worker, dead = _make_worker(threadpool, tasks, name="Thread pool #worker")
        entry.wait()
        _retire(worker, dead)
        assert seen == ["named-task"]
        assert worker.name == "Thread pool #worker"

    def test_the_worker_name_returns_after_a_failing_task(self):
        """A raising task does not leave the worker renamed."""
        tasks: queue.Queue = queue.Queue()

        def boom():
            raise RuntimeError("x")

        entry = threadpool.ThreadTask("failing-task", boom)
        tasks.put(entry)
        worker, dead = _make_worker(threadpool, tasks, name="Thread pool #worker")
        with pytest.raises(RuntimeError):
            entry.wait()
        _retire(worker, dead)
        assert worker.name == "Thread pool #worker"
        assert entry.returned_value is None

    @settings(max_examples=40, deadline=None)
    @given(
        args=st.lists(st.integers(), max_size=3).map(tuple),
        kwargs=st.dictionaries(st.sampled_from(["a", "b", "alpha", "beta"]), st.integers(), max_size=3),
    )
    def test_args_and_kwargs_reach_the_function(self, args, kwargs):
        """Every mix of positional and keyword arguments is passed through unchanged."""
        tasks: queue.Queue = queue.Queue()
        entry = threadpool.ThreadTask("dispatch", lambda *a, **k: (a, k), *args, **kwargs)
        tasks.put(entry)
        worker, dead = _make_worker(threadpool, tasks)
        assert entry.wait_return() == (args, kwargs)
        _retire(worker, dead)


class TestProcessWorker:
    """What only the process pool's worker does."""

    def _run(self, *entries, progress=None):
        tasks: queue.Queue = queue.Queue()
        for entry in entries:
            tasks.put(entry)
        stderr = io.StringIO()
        with mock.patch("sys.stderr", new=stderr), \
                mock.patch.object(processpool.nornir_pools, "_PrintProgressUpdate",
                                  new=progress or mock.Mock()):
            worker, dead = _make_worker(processpool, tasks)
            for entry in entries:
                assert entry.completed.wait(_RETIRE_TIMEOUT)
            tasks.join()
            _retire(worker, dead)
        return stderr.getvalue()

    def test_a_command_reports_its_output_and_return_code(self):
        """stdout is decoded, raw bytes kept in ``returned_value``, return code 0."""
        entry = processpool.ImmediateProcessTask("echo", "echo hello", shell=True)
        self._run(entry)
        assert entry.exception is None
        assert entry.returncode == 0
        assert "hello" in entry.stdoutdata
        assert isinstance(entry.returned_value, tuple)
        assert isinstance(entry.returned_value[0], bytes)
        assert entry.task_end_time is not None
        assert entry.wait_return() == entry.stdoutdata

    def test_a_nonzero_exit_becomes_a_called_process_error(self):
        """A failed command is an exception on the task, carrying its return code."""
        entry = processpool.ImmediateProcessTask("exit3", "exit 3", shell=True)
        self._run(entry)
        assert entry.returncode == 3
        assert isinstance(entry.exception, subprocess.CalledProcessError)
        assert entry.exception.returncode == 3
        with pytest.raises(subprocess.CalledProcessError):
            entry.wait()

    def test_a_launch_error_is_written_to_stderr_and_clears_the_outputs(self):
        """A task that cannot start: traceback on stderr naming it, outputs None, code -1."""
        entry = processpool.ImmediateProcessTask("not-a-command", _NOT_A_COMMAND)
        err = self._run(entry)
        assert "*** not-a-command" in err
        assert "TypeError" in err
        assert isinstance(entry.exception, TypeError)
        assert entry.returncode == -1
        assert entry.stdoutdata is None
        assert entry.stderrdata is None
        assert entry.returned_value is None
        assert entry.task_end_time is not None

    def test_queue_depth_is_reported_while_work_remains(self):
        """After a task, a non-empty queue prints its depth; an empty one prints nothing."""
        progress = mock.Mock()
        first = processpool.ImmediateProcessTask("first", "echo 1", shell=True)
        second = processpool.ImmediateProcessTask("second", "echo 2", shell=True)
        self._run(first, second, progress=progress)
        assert progress.call_count == 1
        (text,), _ = progress.call_args
        assert "Jobs Queued: 1" in text
