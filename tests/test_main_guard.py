"""A process pool started from a script's unguarded top-level code fails at once instead of hanging.

Docs RC round 43: with ``spawn`` or ``forkserver`` every worker re-runs the script, dies trying to start the same
pool ("bootstrapping phase"), and ``multiprocessing.Pool`` respawns it forever, so the parent waited until Ctrl+C.
The scripts run in a subprocess with a timeout; on timeout the whole process tree is killed.
"""

from __future__ import annotations

import operator
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

import nornir_pools
from nornir_pools import main_guard

_TIMEOUT_S = 120

_PRELUDE = """\
import multiprocessing
import operator

import nornir_pools
"""

_UNGUARDED = _PRELUDE + """\
multiprocessing.set_start_method('spawn', force=True)
pool = nornir_pools.GetMultithreadingPool('main-guard-test', num_threads=2)
print('RESULT', pool.add_task('add', operator.add, 40, 2).wait_return(), flush=True)
"""

_GUARDED = _PRELUDE + """\
if __name__ == '__main__':
    multiprocessing.set_start_method('spawn', force=True)
    pool = nornir_pools.GetMultithreadingPool('main-guard-test', num_threads=2)
    print('RESULT', pool.add_task('add', operator.add, 40, 2).wait_return(), flush=True)
    nornir_pools.ClosePools()
"""


def _kill_tree(proc: subprocess.Popen) -> None:
    """Kill *proc* and every worker it started."""
    if sys.platform == 'win32':
        subprocess.run(['taskkill', '/T', '/F', '/PID', str(proc.pid)], capture_output=True, check=False)
    else:
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait()


class TestMainGuardSubprocess(unittest.TestCase):

    def _run(self, script: str) -> tuple[int, str]:
        """Run *script* as __main__; (exit code, stdout + stderr). Fails the test when it outlives the timeout."""
        work = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, work, ignore_errors=True)
        path = os.path.join(work, 'script.py')
        log = os.path.join(work, 'out.txt')
        with open(path, 'w', encoding='utf-8') as f:
            f.write(script)
        kwargs: dict = ({'creationflags': subprocess.CREATE_NEW_PROCESS_GROUP} if sys.platform == 'win32'
                        else {'start_new_session': True})
        with open(log, 'w', encoding='utf-8') as out:
            proc = subprocess.Popen([sys.executable, path], stdout=out, stderr=subprocess.STDOUT, cwd=work, **kwargs)
            try:
                code = proc.wait(timeout=_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                _kill_tree(proc)
                code = None
        with open(log, encoding='utf-8', errors='replace') as f:
            text = f.read()
        self.assertIsNotNone(code, f'script still running after {_TIMEOUT_S} s:\n{text[-2000:]}')
        return code, text  # type: ignore[return-value]

    def test_unguarded_script_fails_with_the_guard_message(self) -> None:
        code, text = self._run(_UNGUARDED)
        self.assertNotEqual(0, code, text)
        self.assertIn('MissingMainGuardError', text)
        self.assertIn('if __name__ == "__main__":', text)
        self.assertIn('line 7', text)
        self.assertNotIn('bootstrapping phase', text)  # no worker was started

    def test_guarded_script_runs(self) -> None:
        code, text = self._run(_GUARDED)
        self.assertEqual(0, code, text)
        self.assertIn('RESULT 42', text)


class TestPoolStartFailure(unittest.TestCase):

    def test_failed_start_leaves_no_task_to_wait_on(self) -> None:
        """add_task registered the task before starting the pool; when the start raised, ClosePools at exit waited
        on that entry forever."""
        pool = nornir_pools.GetMultithreadingPool('main-guard-start-failure', num_threads=1)
        self.addCleanup(pool.shutdown)
        with mock.patch.object(main_guard, 'check_main_guard', side_effect=main_guard.MissingMainGuardError('x')), \
                self.assertRaises(main_guard.MissingMainGuardError):
            pool.add_task('add', operator.add, 40, 2)
        self.assertEqual({}, pool._active_tasks)
        pool.wait_completion(timeout=5)


class TestConditionalLines(unittest.TestCase):

    def test_lines(self) -> None:
        source = textwrap.dedent("""\
            import x
            x.start()
            if __name__ == '__main__':
                x.start()
            for i in range(2):
                x.start()
            if x.parent_process() is None:
                x.start()
            y = x.start() if x.ok else None
            """)
        self.assertEqual([False, False, True, True, False, False, True, True, True],
                         [main_guard._line_is_conditional(source, n) for n in range(1, 10)])

    def test_unparseable_source_is_not_refused(self) -> None:
        self.assertIsNone(main_guard._line_is_conditional('def (', 1))

    def test_fork_is_never_refused(self) -> None:
        main_guard.check_main_guard('fork')  # returns before looking at __main__


if __name__ == '__main__':
    unittest.main()
