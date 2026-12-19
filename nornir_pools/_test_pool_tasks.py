"""Importable worker callables for nornir-pools test multiprocessing."""

from __future__ import annotations

import os
import random
import time

FILENAME_TEMPLATE = "%04d.txt"


def CreateFile(path: str, number: int) -> None:
    """Create ``<number>.txt`` in ``path`` containing ``number``."""
    filename = FILENAME_TEMPLATE % number
    filenamefullpath = os.path.join(path, filename)
    with open(filenamefullpath, "w+", encoding="utf-8") as hFile:
        hFile.write(str(number))


def ReadFile(path: str, number: int) -> int:
    filename = FILENAME_TEMPLATE % number
    filenamefullpath = os.path.join(path, filename)
    with open(filenamefullpath, "r", encoding="utf-8") as hFile:
        return int(hFile.read())


def SleepForRandomTime(MaxTime: float = 0.25) -> int:
    """Sleep for a random duration and return worker pid."""
    sleepTime = random.random() * MaxTime
    time.sleep(sleepTime)
    return os.getpid()


def CreateFileWithDelay(path: str, number: int) -> None:
    SleepForRandomTime()
    CreateFile(path, number)


def ReadFileWithDelay(path: str, number: int) -> int:
    SleepForRandomTime()
    return ReadFile(path, number)


class IntentionalPoolException(Exception):
    pass


def RaiseException(msg: str | None = None) -> None:
    if msg is None:
        msg = ""
    raise IntentionalPoolException(msg)


def SquareTheNumberWithDelay(num: float) -> float:
    SleepForRandomTime()
    return SquareTheNumber(num)


def SquareTheNumber(num: float) -> float:
    return num * num


def ReportBlasThreads(_: int) -> int:
    """Largest BLAS/OpenMP thread pool this worker reports (threadpoolctl).

    Apple Accelerate (macOS NumPy wheels) is invisible to threadpoolctl; with no pool to report, return the
    VECLIB_MAXIMUM_THREADS cap Accelerate reads instead, or 0 when it is unset.
    """
    import numpy  # noqa: F401 - load the BLAS so threadpoolctl can see it
    from threadpoolctl import threadpool_info

    pools = [info['num_threads'] for info in threadpool_info()]
    if pools:
        return max(pools)
    return int(os.environ.get('VECLIB_MAXIMUM_THREADS') or 0)


def SetEnvironment(name: str, value: str) -> None:
    """Worker initializer for tests: set one environment variable."""
    os.environ[name] = value


def GetEnvironment(name: str) -> str | None:
    """Return one environment variable as the worker sees it."""
    return os.environ.get(name)


WORKER_INIT_HOOK_ENV = 'NORNIR_TEST_WORKER_INIT_HOOK'


def MarkWorkerInitHookRan() -> None:
    """Worker-init hook for tests: set ``WORKER_INIT_HOOK_ENV`` to ``1``."""
    os.environ[WORKER_INIT_HOOK_ENV] = '1'
