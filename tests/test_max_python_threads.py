"""MAX_PYTHON_THREADS caps pool sizes, and one log line confirms the cap when it applies."""
from unittest import mock

import pytest

import nornir_pools


@pytest.fixture(autouse=True)
def _fresh_log_state(monkeypatch):
    monkeypatch.setattr(nornir_pools, "_max_python_threads_logged", None)


def test_limit_that_applies_is_logged_once_with_its_value(monkeypatch) -> None:
    """Docs RC (1.7.37): the check was inverted, so a run with the limit in force had no line confirming it."""
    monkeypatch.setenv("MAX_PYTHON_THREADS", "4")
    with mock.patch.object(nornir_pools.prettyoutput, "Log") as log:
        assert nornir_pools.ApplyOSThreadLimit(32) == 4
        assert nornir_pools.ApplyOSThreadLimit(16) == 4
    log.assert_called_once()
    message = log.call_args.args[0]
    assert "4 threads" in message and "MAX_PYTHON_THREADS" in message and "32 requested" in message


def test_limit_that_does_not_apply_is_not_logged(monkeypatch) -> None:
    monkeypatch.setenv("MAX_PYTHON_THREADS", "64")
    with mock.patch.object(nornir_pools.prettyoutput, "Log") as log:
        assert nornir_pools.ApplyOSThreadLimit(8) == 8
    log.assert_not_called()


def test_no_limit_without_the_variable(monkeypatch) -> None:
    monkeypatch.delenv("MAX_PYTHON_THREADS", raising=False)
    with mock.patch.object(nornir_pools.prettyoutput, "Log") as log:
        assert nornir_pools.ApplyOSThreadLimit(8) == 8
    log.assert_not_called()
