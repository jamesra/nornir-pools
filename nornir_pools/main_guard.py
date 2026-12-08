"""Fail fast when a process pool is started from a script's unguarded top-level code.

With the ``spawn`` and ``forkserver`` start methods (Windows, macOS, and Linux since Python 3.14) every worker
re-runs the parent's ``__main__`` module as ``__mp_main__``. A script without ``if __name__ == "__main__":`` makes
each worker start the same pool again, which multiprocessing refuses in the worker ("bootstrapping phase"), so the
worker dies before taking a task. ``multiprocessing.Pool`` replaces dead workers forever and the parent waits on
its tasks until Ctrl+C (Docs RC round 43). This check runs in the parent before any worker starts.
"""

from __future__ import annotations

import ast
import multiprocessing
import multiprocessing.spawn
import os
import sys
from types import FrameType, ModuleType

# Nodes that can keep a top-level statement out of the workers' re-run of __main__. Any condition counts, not only
# ``__name__ == "__main__"``, so a script with its own idiom (``parent_process() is None``) is never refused.
_CONDITIONAL_NODES = (ast.If, ast.IfExp, ast.Match)


class MissingMainGuardError(RuntimeError):
    """A process pool was started from top-level code that every worker would run again."""


def _main_module_frame(main: ModuleType) -> FrameType | None:
    """The frame running ``__main__``'s top-level code, when this call came from it; else None."""
    main_globals = main.__dict__
    frame = sys._getframe(1)
    while frame is not None:
        if frame.f_globals is main_globals and frame.f_code.co_name == '<module>':
            return frame
        frame = frame.f_back
    return None


def _workers_rerun_main(main: ModuleType) -> bool:
    """Whether a spawned worker runs ``__main__`` again, by the rules ``multiprocessing.spawn.prepare`` applies."""
    data = multiprocessing.spawn.get_preparation_data('nornir_pools')
    name = data.get('init_main_from_name')
    if name is not None:
        return name != '__main__' and not name.endswith('.__main__')
    path = data.get('init_main_from_path')
    if path is None:
        return False
    return os.path.splitext(os.path.basename(path))[0] != 'ipython'


def _line_is_conditional(source: str, line: int) -> bool | None:
    """Whether *line* of the module *source* lies inside a conditional; None when the source does not parse."""
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return None
    for node in ast.walk(tree):
        if isinstance(node, _CONDITIONAL_NODES) and node.lineno <= line <= (node.end_lineno or node.lineno):
            return True
    return False


def check_main_guard(start_method: str | None = None) -> None:
    """Raise :class:`MissingMainGuardError` when starting a process pool here would make every worker start it again.

    Raises only when all hold: this is not a worker still bootstrapping (multiprocessing raises its own error there),
    the start method is not ``fork``, workers re-run ``__main__``, the call comes from ``__main__``'s top-level code,
    and that line is in no ``if`` (or other conditional) of the script. Anything it cannot read lets the pool start
    as before. Costs one stack walk, plus one parse of the script when the call comes from its top level.

    :param start_method: The start method the pool will use; the default context's when None.
    """
    if getattr(multiprocessing.current_process(), '_inheriting', False):
        return
    method = start_method if start_method is not None else multiprocessing.get_start_method()
    if method == 'fork':
        return
    main = sys.modules.get('__main__')
    if main is None:
        return
    frame = _main_module_frame(main)
    if frame is None:
        return
    path = getattr(main, '__file__', None)
    if not path or not _workers_rerun_main(main):
        return
    line = frame.f_lineno
    try:
        with open(path, encoding='utf-8') as f:
            source = f.read()
    except (OSError, UnicodeDecodeError):
        return
    if _line_is_conditional(source, line) is not False:
        return
    raise MissingMainGuardError(
        f'A process pool was started from the top-level code of {path} (line {line}). With the "{method}" start '
        f'method (Windows, macOS, and Linux since Python 3.14) every worker re-runs that code and would start the '
        f'pool again, so the workers die and the pool never finishes. Put the script\'s top-level code under '
        f'`if __name__ == "__main__":`.')
