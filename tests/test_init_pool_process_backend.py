"""``init_pool_process`` runs the worker-init hooks that higher packages register.

A forked worker inherits the parent's already-imported modules, so a GPU parent hands its
child an active CuPy backend without any module-level import re-running.  The child then
initializes CUDA the first time it touches tile or transform work, inside a forked process --
which is exactly the configuration the CUDA runtime does not support.

nornir_imageregistration registers ``computational_lib.ConfigureForkPoolWorker`` as a worker-init
hook to correct that.  nornir_pools sits below nornir_imageregistration and never imports it
(docs/decisions/0001-pools-worker-init-hook.md), so these tests pin the hook mechanism: every
registered hook runs once per worker, spawned workers get the parent's hooks through the
initializer arguments, and nornir_pools starts workers with nornir_imageregistration absent.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
import unittest
from unittest import mock

import nornir_pools
from nornir_pools import _test_pool_tasks
from nornir_pools.multiprocessthreadpool import MultiprocessThreadPool


class _IsolatedRegistry(unittest.TestCase):
    """Give each test an empty hook registry and restore the real one afterwards."""

    def setUp(self):
        patcher = mock.patch.object(nornir_pools, '_worker_init_hooks', [])
        patcher.start()
        self.addCleanup(patcher.stop)


class TestRegisteredHooksRun(_IsolatedRegistry):

    def test_a_registered_hook_is_called(self):
        hook = mock.Mock()
        nornir_pools.register_worker_init(hook)

        nornir_pools.init_pool_process()

        hook.assert_called_once_with()

    def test_registering_twice_runs_the_hook_once(self):
        hook = mock.Mock()
        nornir_pools.register_worker_init(hook)
        nornir_pools.register_worker_init(hook)

        nornir_pools.init_pool_process()

        hook.assert_called_once_with()
        self.assertEqual(nornir_pools.worker_init_hooks(), (hook,))

    def test_hooks_run_in_registration_order(self):
        calls = []
        first, second = mock.Mock(side_effect=lambda: calls.append(1)), mock.Mock(side_effect=lambda: calls.append(2))
        nornir_pools.register_worker_init(first)
        nornir_pools.register_worker_init(second)

        nornir_pools.init_pool_process()

        self.assertEqual(calls, [1, 2])

    def test_passed_hooks_run_with_an_empty_registry(self):
        """A spawned worker starts with an empty registry; the parent's hooks arrive as initargs."""
        hook = mock.Mock()

        nornir_pools.init_pool_process(init_hooks=(hook,))

        hook.assert_called_once_with()

    def test_a_hook_both_passed_and_registered_runs_once(self):
        """Unpickling a passed hook imports its module, which registers the same function."""
        hook, inherited = mock.Mock(), mock.Mock()
        nornir_pools.register_worker_init(hook)
        nornir_pools.register_worker_init(inherited)

        nornir_pools.init_pool_process(init_hooks=(hook,))

        hook.assert_called_once_with()
        inherited.assert_called_once_with()

    def test_hooks_run_even_when_no_logging_queue_is_supplied(self):
        """Queue logging is optional; skipping it must not skip the hooks."""
        hook = mock.Mock()
        nornir_pools.register_worker_init(hook)

        nornir_pools.init_pool_process(logging_queue=None)

        hook.assert_called_once_with()

    def test_queue_logging_is_configured_before_the_hooks_run(self):
        order = []
        hook = mock.Mock(side_effect=lambda: order.append('hook'))
        nornir_pools.register_worker_init(hook)
        queue = object()
        with mock.patch('nornir_pools.nornir_logging_misc.ConfigureWorkerQueueLogging',
                        side_effect=lambda **kwargs: order.append('logging')) as configure_logging:
            nornir_pools.init_pool_process(logging_queue=queue, logging_level=10)

        configure_logging.assert_called_once_with(log_queue=queue, level=10)
        self.assertEqual(order, ['logging', 'hook'])

    def test_the_lock_is_still_published_for_the_legacy_api(self):
        sentinel = object()

        nornir_pools.init_pool_process(the_lock=sentinel)

        self.assertIs(sentinel, nornir_pools.shared_lock)


class TestPoolWorkersRunTheParentsHooks(_IsolatedRegistry):
    """The real pool, with its default start method (spawn on Windows, forkserver on Linux 3.14)."""

    def test_a_hook_registered_in_the_parent_runs_in_every_worker(self):
        nornir_pools.register_worker_init(_test_pool_tasks.MarkWorkerInitHookRan)
        pool = MultiprocessThreadPool('worker-init-hook-test', num_workers=2)
        try:
            tasks = [pool.add_task(str(i), _test_pool_tasks.GetEnvironment, _test_pool_tasks.WORKER_INIT_HOOK_ENV)
                     for i in range(4)]
            seen = {task.wait_return() for task in tasks}
        finally:
            pool.shutdown()

        self.assertEqual(seen, {'1'})
        self.assertNotIn(_test_pool_tasks.WORKER_INIT_HOOK_ENV, os.environ, 'the hook must not run in the parent')


class TestItWorksWithoutImageRegistration(unittest.TestCase):
    """nornir_pools is the lower package: it imports and starts workers without its consumer present."""

    def test_nornir_pools_never_imports_imageregistration(self):
        script = textwrap.dedent(
            """
            import importlib.abc
            import json
            import sys

            class Refuse(importlib.abc.MetaPathFinder):
                def find_spec(self, name, path=None, target=None):
                    if name.split('.')[0] == 'nornir_imageregistration':
                        raise ImportError('pretending nornir_imageregistration is not installed')
                    return None

            sys.meta_path.insert(0, Refuse())
            import nornir_pools
            nornir_pools.init_pool_process()
            print(json.dumps({
                'imported': [m for m in sys.modules if m.split('.')[0] == 'nornir_imageregistration'],
                'hooks': len(nornir_pools.worker_init_hooks()),
            }))
            """
        )
        completed = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True, check=False,
                                   timeout=120)

        self.assertEqual(completed.returncode, 0, completed.stderr)
        result = json.loads(completed.stdout.strip().splitlines()[-1])
        self.assertEqual(result, {'imported': [], 'hooks': 0})


class TestTheParentProcessIsUnaffected(unittest.TestCase):
    """The initializer is importable and callable in the parent; there it must change nothing."""

    def test_calling_it_in_the_parent_leaves_the_active_backend_alone(self):
        try:
            import nornir_imageregistration
        except ImportError:
            self.skipTest("nornir_imageregistration not installed (optional for pools package CI)")

        before = nornir_imageregistration.GetActiveComputationLib()

        nornir_pools.init_pool_process()

        self.assertEqual(before, nornir_imageregistration.GetActiveComputationLib())


if __name__ == '__main__':
    unittest.main()
