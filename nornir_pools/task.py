import datetime
import math
import threading
import time
import weakref
from abc import ABC, abstractmethod
from typing import Any

#: Console column where a finished task's elapsed time starts in "--- <name>   <time>" lines. Chosen by eye.
ELAPSED_TIME_COLUMN = 70

class Task(ABC):
    """
    Represents a task assigned to a pool.  Responsible for allowing the caller to wait for task completion, raising any exceptions, and returning data from the call.
    Task objects are created by adding tasks or processes to the pools.  They are not intended to be created directly by callers.
    """

    __next_id: int = 0
    __task_id__: int
    __id_lock: threading.Lock = threading.Lock()
    task_start_time: float
    task_end_time: float | None = None

    name: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]

    @property
    def task_id(self) -> int:
        """Unique ID of task"""
        return self.__task_id__

    @classmethod
    def generate_id(cls) -> int:
        """Returns the next unique ID for a task.  Thread safe."""
        with cls.__id_lock:
            _id = cls.__next_id
            cls.__next_id += 1
            return _id

    @property
    def elapsed_time(self) -> float:
        """If the task is completed, returns the time to completion.  If the task is still running,
        returns the time from the start of the task to the current time"""
        endtime = time.monotonic() if self.task_end_time is None else self.task_end_time
        return endtime - self.task_start_time

    @property
    def elapsed_time_str(self) -> str:
        """Formats the elapsed time as a string in the format HH:MM:SS.ssss"""
        t_delta = self.elapsed_time

        seconds = math.fmod(t_delta, 60)
        seconds_str = "%02.5g" % seconds
        return str(time.strftime('%H:%M:', time.gmtime(t_delta))) + seconds_str

    def __init__(self, name, *args, **kwargs):
        """
        :param str name: friendly name of the task. Does not need to be unique
        """
        self.__task_id__ = Task.generate_id()
        self.args = args
        self.kwargs = kwargs
        self.name = name  # name of the task, used for debugging
        self.task_start_time = time.monotonic()
        self.task_end_time = None
        self._pool_ref = None

    @property
    def pool(self):
        """The pool that created this task, or None if it did not record itself.

        Held weakly: a task object outliving its pool must not keep the pool, and its
        worker threads, alive. Set by the creating pool rather than passed to __init__,
        because ``*args``/``**kwargs`` there belong to the task's function.

        Knowing the owning pool is what lets a blocking wait notice that it is running on
        one of that same pool's workers, which starves the worker the awaited task needs.
        """
        return None if self._pool_ref is None else self._pool_ref()

    @pool.setter
    def pool(self, value):
        self._pool_ref = None if value is None else weakref.ref(value)

    def set_completion_time(self):
        """Marks the current time as the task completion time.  Will only set completion time on the first call."""
        if self.task_end_time is None:
            self.task_end_time = time.monotonic()

    def __str__(self):
        time_position = ELAPSED_TIME_COLUMN
        time_str = self.elapsed_time_str
        out_string = "--- {0}".format(self.name)
        pad = time_position - len(out_string)
        if pad > 0:
            out_string += " " * pad
        out_string += time_str
        return out_string

    @abstractmethod
    def wait(self):
        """
        Wait for task to complete, does not return a value

        :raises Exception: Exceptions raised during task execution are re-raised on the thread calling wait
        """

        raise NotImplementedError()

    @abstractmethod
    def wait_return(self) -> Any:
        """
        Wait for task to complete and return the value

        :return: The output of the task function or the stdout text of a called process

        :raises Exception: Exceptions raised during task execution are re-raised on the thread calling wait_return
        """
        raise NotImplementedError()

    @abstractmethod
    def iscompleted(self) -> bool:
        """
        Non-blocking test to determine if task has completed.  No exception is raised if the task raised an exception during execution until wait or wait_return is called.

        :return: True if the task is completed, otherwise False
        :rtype: bool
        """
        raise NotImplementedError()

    def __eq__(self, other):
        if not isinstance(other, Task):
            return False

        return self.__task_id__ == other.__task_id__

    def __hash__(self):
        return self.__task_id__


class TaskWithEvent(Task, ABC):
    """
    Task object with built-in event for completion
    """
    returncode: int  # The return code from the process or function
    completed: threading.Event  # The event that task creators can look at to know if the task is completed

    def __init__(self, name: str, *args, **kwargs):
        super(TaskWithEvent, self).__init__(name, *args, **kwargs)
        self.completed = threading.Event()  # The event that task creators can look at to know if the task completes
        self.returncode = 0

    @property
    def iscompleted(self) -> bool:
        """
        Non-blocking test to determine if task has completed.  No exception is raised if the task raised an exception during execution until wait or wait_return is called.

        :return: True if the task is completed, otherwise False
        :rtype: bool
        """
        return self.completed.is_set()

    def wait(self):
        self.completed.wait()


class SerialTask(Task):
    """Used for debugging and profiling.  Returns a task object but the function has been run serially."""

    def __init__(self, name: str, retval: Any, *args, exception: BaseException | None = None, **kwargs):
        super(SerialTask, self).__init__(name, *args, **kwargs)
        self._retval = retval
        self._exception = exception
        self.returncode = 0 if exception is None else 1  # type: int

    @property
    def iscompleted(self) -> bool:
        return True

    def wait(self):
        """Raise what the function raised, as ThreadTask.wait and ProcessTask.wait do.

        Returning silently here dropped the exception that add_task deferred (C13-B010) for every
        caller that collects with wait(): ShadeCorrect then failed a bare assert with the cause lost.
        """
        if self._exception is not None:
            raise self._exception
        return

    def wait_return(self):
        """Return the function's result, or raise what it raised, as the other pools' tasks do."""
        if self._exception is not None:
            raise self._exception
        return self._retval
