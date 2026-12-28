"""How uvicorn runs chat-service, in one place: the container (Dockerfile CMD), local runs and the
tests all use this, so the WebSocket limits below can't drift apart.

Start: uv run python -m chat_service.server --host 127.0.0.1 --port 8002

Why the WebSocket limits matter (docs/GATEWAY.md R6.2): uvicorn reads a whole message into memory
before our app sees it, and its default limit is 16 MiB. The gateway's own size check
(MAX_FRAME_BYTES, 520 KiB) runs only after that, so a few sockets sending 16 MiB messages could
exhaust the pod's 256 MiB. With `ws_max_size` just above our limit, uvicorn itself closes a socket
that sends a bigger message, with 1009 ("message too big"), before buffering it.
"""

import argparse
from typing import Any

import uvicorn

from chat_service.config import Settings, get_settings

# Room above MAX_FRAME_BYTES, so a frame a little over our limit still gets the friendlier
# {"type":"error","error":"frame_too_large"} from the gateway instead of a close.
WS_MAX_SIZE_SLACK_BYTES = 1024


def websocket_limits(settings: Settings) -> dict[str, Any]:
    """uvicorn's WebSocket options (keyword arguments of uvicorn.Config / uvicorn.run)."""
    return {
        # Pinned rather than "auto": the memory reasoning below depends on this implementation.
        # After each complete message it stops reading the socket until the app has taken the
        # message, so at most one message per socket waits in memory; the gateway reads the next
        # frame only after the chat handler answered (one frame at a time), and meanwhile the rest
        # waits in the kernel's TCP buffers (backpressure).
        "ws": "websockets-sansio",
        "ws_max_size": settings.max_frame_bytes + WS_MAX_SIZE_SLACK_BYTES,
        # Only read by the older "websockets" implementation (not the one above). Set to 1 anyway,
        # so switching implementations can't quietly allow 32 queued messages per socket again:
        # one frame at a time never needs more than one waiting.
        "ws_max_queue": 1,
        # Keepalive: uvicorn's default WebSocket pings (every 20 s, 20 s to answer) stay as they are
        # (docs/GATEWAY.md §6).
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run chat-service with uvicorn.")
    parser.add_argument("--host", default="0.0.0.0")  # noqa: S104 (in the container: all interfaces)
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    uvicorn.run(
        "chat_service.main:app",
        host=args.host,
        port=args.port,
        # Take the client's IP from X-Forwarded-For, but only when the request comes from the k3s
        # pod network (10.42.0.0/16), where the HAProxy ingress runs. Trusting "*" would let
        # clients fake their IP by sending the header themselves.
        proxy_headers=True,
        forwarded_allow_ips="10.42.0.0/16",
        server_header=False,
        **websocket_limits(get_settings()),
    )


if __name__ == "__main__":
    main()
