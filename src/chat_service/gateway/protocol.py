"""The socket protocol's fixed names: frame types, error codes, close codes (docs/GATEWAY.md §1)."""

import json
from typing import Any

SUPPORTED_PROTOCOLS = frozenset({1})
MIN_PROTOCOL = min(SUPPORTED_PROTOCOLS)

# Frames the gateway handles itself.
AUTH = "auth"
PING = "ping"
# Requests forwarded to the chat handler (docs/GATEWAY.md R7.5). Any other type is not forwarded:
# with a `ref` it gets error unknown_type, without one it is ignored. Adding a type here opens a
# new chat operation to the app.
CHAT_TYPES = frozenset({"send", "create_conversation"})


class Close:
    """WebSocket close codes. 1xxx are standard; 4000-4999 are ours (the app branches on them)."""

    SHUTTING_DOWN = 1012  # standard "service restart"
    TRY_AGAIN_LATER = 1013  # standard; JWKS unreachable, or too many unauthenticated sockets
    AUTH_TIMEOUT = 4001
    INVALID_TOKEN = 4002
    TOKEN_EXPIRED = 4003
    SIGNED_OUT = 4004
    UPGRADE_REQUIRED = 4005
    REPLACED = 4006
    RATE_LIMITED = 4007


class Error:
    """The `error` values of {"type":"error",...} frames."""

    AUTH_TIMEOUT = "auth_timeout"
    INVALID_TOKEN = "invalid_token"  # noqa: S105 (an error code, not a password)
    TOKEN_EXPIRED = "token_expired"  # noqa: S105
    UNAVAILABLE = "unavailable"
    REPLACED = "replaced"
    RATE_LIMITED = "rate_limited"
    FRAME_TOO_LARGE = "frame_too_large"
    BAD_FRAME = "bad_frame"
    UNKNOWN_TYPE = "unknown_type"


def error(code: str, answering: dict[str, Any] | None = None) -> dict[str, Any]:
    """{"type":"error","error":code}, plus the "ref" of the frame being answered, if it had one."""
    frame: dict[str, Any] = {"type": "error", "error": code}
    if answering is not None and "ref" in answering:
        frame["ref"] = answering["ref"]
    return frame


def unknown_type(answering: dict[str, Any]) -> dict[str, Any]:
    """The answer to a request (a frame with a `ref`) of a type nobody handles. It carries a
    `message`, like every reply to a request (ARCHITECTURE.md §5.6)."""
    return {**error(Error.UNKNOWN_TYPE, answering), "message": "unknown frame type"}


SIGNED_OUT_FRAME: dict[str, Any] = {"type": "signed_out"}
AUTH_REQUIRED_FRAME: dict[str, Any] = {"type": "auth_required"}
RESYNC_FRAME: dict[str, Any] = {"type": "resync"}
PONG_FRAME: dict[str, Any] = {"type": "pong"}
UPGRADE_REQUIRED_FRAME: dict[str, Any] = {"type": "upgrade_required", "min_protocol": MIN_PROTOCOL}


def auth_ok(exp: int) -> dict[str, Any]:
    return {"type": "auth_ok", "exp": exp}


def encode(frame: dict[str, Any]) -> str:
    """Compact JSON, as sent on the socket."""
    return json.dumps(frame, separators=(",", ":"))
