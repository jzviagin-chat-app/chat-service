"""JSON logs: one JSON object per line on stdout, which Alloy ships to Loki.

Same format as auth-service (ARCHITECTURE.md section 6): ts, level, logger, msg, service, pod, plus
any `extra=` fields, and `trace_id` + `span_id` when the line is written inside a span (one span per
frame, core/tracing.py): Grafana links it to the trace in Tempo.
Never log message contents, tokens or phone numbers.
"""

import json
import logging
import sys
import traceback
from datetime import UTC, datetime
from typing import Any, override

from opentelemetry import trace

# Attributes every LogRecord has; anything else was passed via `extra=` and is logged as a field.
_STANDARD_ATTRS = set(logging.makeLogRecord({}).__dict__) | {
    "message",
    "asctime",
    "taskName",
    "color_message",  # uvicorn duplicate of msg with terminal colors
}


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str, pod: str) -> None:
        super().__init__()
        self._static = {"service": service, "pod": pod}

    @override
    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname.lower(),
            "logger": record.name,
            "msg": record.getMessage(),
            **self._static,
        }
        # The span being handled right now (from a contextvar, so it follows the frame across
        # awaits). With tracing off there is never a valid one, and the fields are left out.
        span = trace.get_current_span().get_span_context()
        if span.is_valid:
            entry["trace_id"] = trace.format_trace_id(span.trace_id)
            entry["span_id"] = trace.format_span_id(span.span_id)
        for key, value in record.__dict__.items():
            if key not in _STANDARD_ATTRS and not key.startswith("_"):
                entry[key] = value
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        # json.dumps escapes newlines inside values, so a stack trace still makes one line.
        return json.dumps(entry, default=str)


class _DropHealthChecks(logging.Filter):
    """Kubernetes probes hit /healthz and /livez every few seconds: keep them out of the logs."""

    @override
    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        return "/healthz" not in message and "/livez" not in message


def setup_logging(level: str, service: str, pod: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service, pod))

    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)

    # uvicorn configures its own loggers; route them through the same JSON handler.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        lg = logging.getLogger(name)
        lg.handlers.clear()
        lg.propagate = True
    logging.getLogger("uvicorn.access").addFilter(_DropHealthChecks())
    # httpx logs every outgoing request (the JWKS fetch) at INFO: keep only its warnings and errors.
    logging.getLogger("httpx").setLevel(logging.WARNING)


def exception_summary(error: BaseException) -> dict[str, str]:
    """`extra=` fields for an exception that may carry frame data in its message (e.g. a bug in
    the chat handler): its type and where it was raised (file:line in function, outermost
    first), never its message or variables. Use instead of log.exception in those places."""
    frames = traceback.extract_tb(error.__traceback__)
    return {
        "error": type(error).__name__,
        "where": " > ".join(f"{f.filename}:{f.lineno} in {f.name}" for f in frames),
    }
