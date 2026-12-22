# threadpool.py

# Initially patterned from http://code.activestate.com/recipes/577187-python-thread-pool/
# Made awesomer by James Anderson
# Made prettier by James Tucker

import math
# import traceback
import time
from typing import Any, Callable

import nornir_pools
import nornir_pools.poolbase as poolbase
import nornir_pools.task as task
from nornir_shared import prettyoutput


# import os
# import logging


class ThreadTask(task.TaskWithEvent):
    _exception: Exception | None = None
    _returned_value: int | None = None
    func: Callable

    @property
    def exception(self) -> Exception | None:
        return self._exception

    @exception.setter
    def exception(self, val: Exception):
        self._exception = val

    def __init__(self, name: str, func: Callable, *args, **kwargs):

        self.func = func  # Function to be called when Task is removed from queue
        self.returned_value = None  # The value returned by the executing function
        self._exception = None

        super(ThreadTask, self).__init__(name, *args, **kwargs)

    def wait_return(self) -> Any:

        """Waits until the function has completed execution and returns the value returned by the function pointer"""
        self.wait()

        if not self.exception is None:
            raise self.exception

        return self.returned_value

    def wait(self):

        """Wait for task to complete, does not return a value"""

        pool = self.pool
        # called_from_pool_worker() is checked here as well as inside the guard so the
        # ordinary outside-caller wait never pays to build the context manager's
        # generator, which measured 0.87us per call -- worth avoiding in a primitive this
        # hot. The guard re-checks, so it stays correct if called directly.
        if pool is None or not pool.called_from_pool_worker():
            super(ThreadTask, self).wait()
        else:
            # Reported on the shape of the call, not on whether it happened to block. A
            # nested wait that wins the race and finds its child already finished is the
            # same fragile call site as one that deadlocks; which way it goes is a timing
            # accident, so skipping the report when the child got there first would hide
            # exactly the sites worth finding. See #222.
            with pool.nested_wait_guard(self.name):
                super(ThreadTask, self).wait()

        if not self.exception is None:
            raise self.exception

        return


class Worker(poolbase.QueueWorker):
    """Thread executing tasks from a given tasks queue"""

    @staticmethod
    def generate_elapsed_time_str(task_name: str, t_delta: float):
        '''Generate a string describing how long a task took to complete'''
        time_position = task.ELAPSED_TIME_COLUMN

        seconds = math.fmod(t_delta, 60)
        seconds_str = "%02.5g" % seconds
        time_str = str(time.strftime('%H:%M:', time.gmtime(t_delta))) + seconds_str

        out_string = "--- {0}".format(task_name)
        out_string += " " * (time_position - len(out_string))
        out_string += time_str

        return out_string

    def _execute(self, entry: ThreadTask) -> None:
        """Call the task's function under the task's name, storing its result or exception.

        The thread carries the task's name while the function runs, so log records from
        inside the task name it; the worker's own name is restored afterwards.
        """
        original_thread_name = self.name
        self.name = entry.name
        try:
            entry.returned_value = entry.func(*entry.args, **entry.kwargs)
        except Exception as e:
            # The exception is re-raised by the task's wait()/wait_return() on the caller's
            # thread, so it is stored here rather than written out.
            entry.exception = e
        finally:
            self.name = original_thread_name


class ThreadPool(poolbase.LocalThreadPoolBase):
    """Pool of threads consuming tasks from a queue"""

    def add_process(self, name: str, func: Callable, *args, **kwargs):
        raise NotImplementedError()

    # How often workers check for new jobs in the queue

    def __init__(self,
                 name: str,
                 num_workers: int | None = None,
                 WorkerCheckInterval: float | None = None,
                 *args, **kwargs):
        '''
        :param int num_workers: Maximum number of workers in the pool
        :param float WorkerCheckInterval: How long worker threads wait for tasks before shutting down
        '''

        num_workers = nornir_pools.ApplyOSThreadLimit(num_workers)

        super(ThreadPool, self).__init__(num_threads=num_workers, WorkerCheckInterval=WorkerCheckInterval, name=name,
                                         *args, **kwargs)

        self._next_thread_id = 0

        self.logger.info("Creating Thread Pool")
        return

    def add_worker_thread(self) -> Worker:
        assert (self.shutdown_event.is_set() is False)

        worker_name = "Thread pool #%d" % self._next_thread_id
        w = Worker(
            self.tasks,
            self.deadthreadqueue,
            self.shutdown_event,
            float(self.WorkerCheckInterval or 0.0),
            pool=self,
            name=worker_name,
        )
        self._next_thread_id += 1
        return w

    def add_task(self, name: str, func: Callable, *args, **kwargs) -> ThreadTask:

        if func is None:
            prettyoutput.LogErr("Thread pool add task {0} called with 'None' as function".format(name))
        if not callable(func):
            prettyoutput.LogErr(
                "Thread pool add task {0} parameter was non-callable value {1} when it should be passed a function".format(
                    name, func))

        assert (callable(func))
        """Add a task to the queue"""
        assert (self.shutdown_event.is_set() is False)

        # keep_alive_thread is a non-daemon thread started when the queue is non-empty.
        # Python will not shut down while non-daemon threads are alive.  When the queue empties the thread exits.
        # When items are added to the queue we create a new keep_alive_thread as needed

        entry = ThreadTask(name, func, *args, **kwargs)
        # Recorded so a later wait() can tell it is about to block one of this pool's own
        # workers on this pool's own work.
        entry.pool = self
        self.enqueue_task(entry)
        self.add_threads_if_needed()
        self.TryReportPoolLoad()
        return entry


