"""JSON log lines (core/logging.py): one object per line, the fields Loki and Grafana expect."""

import json
import logging
import sys
from collections.abc import Iterator

import pytest

from chat_service.core.logging import JsonFormatter, setup_logging


@pytest.fixture
def restore_logging() -> Iterator[None]:
    """setup_logging changes the process-wide root logger: put it back after the test."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


def _record(msg: str, **extra: object) -> logging.LogRecord:
    record = logging.makeLogRecord({"name": "chat_service.test", "levelname": "INFO", "msg": msg})
    record.__dict__.update(extra)
    return record


def test_a_line_has_the_standard_fields() -> None:
    line = JsonFormatter("chat-service", "chat-pod-1").format(_record("started", environment="dev"))
    entry = json.loads(line)
    assert entry["level"] == "info"
    assert entry["logger"] == "chat_service.test"
    assert entry["msg"] == "started"
    assert entry["service"] == "chat-service"
    assert entry["pod"] == "chat-pod-1"
    assert entry["environment"] == "dev"  # passed with extra=
    assert entry["ts"].endswith("+00:00")  # UTC


def test_an_exception_stays_on_one_line() -> None:
    try:
        raise ValueError("boom\nsecond line")
    except ValueError:
        record = _record("failed")
        record.exc_info = sys.exc_info()
    line = JsonFormatter("chat-service", "p").format(record)
    assert "\n" not in line
    assert "ValueError" in json.loads(line)["exc"]


@pytest.mark.usefixtures("restore_logging")
def test_setup_logging_writes_one_json_line_per_call_to_stdout(
    capsys: pytest.CaptureFixture[str],
) -> None:
    setup_logging("INFO", "chat-service", "chat-pod-1")
    logging.getLogger("chat_service.test").info("hello", extra={"sockets": 3})
    logging.getLogger("chat_service.test").debug("below the level: dropped")
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["msg"] == "hello"
    assert entry["sockets"] == 3
    assert entry["pod"] == "chat-pod-1"


@pytest.mark.usefixtures("restore_logging")
def test_health_check_access_lines_are_dropped(capsys: pytest.CaptureFixture[str]) -> None:
    setup_logging("INFO", "chat-service", "p")
    access = logging.getLogger("uvicorn.access")
    access.info('10.42.0.1 - "GET /healthz HTTP/1.1" 200')
    access.info('10.42.0.1 - "GET /livez HTTP/1.1" 200')
    access.info('10.42.0.1 - "GET /ws HTTP/1.1" 101')
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1
    assert "/ws" in json.loads(lines[0])["msg"]
