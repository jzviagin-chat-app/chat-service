"""Placeholder WebSocket echo at /ws, kept from the old app.py: it proves the ingress, the load
balancing and the deploy pipeline. PR 2 (the gateway) replaces it with the real socket."""

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from chat_service.config import get_settings

router = APIRouter()


@router.websocket("/ws")
async def echo(websocket: WebSocket) -> None:
    s = get_settings()
    name = s.instance or s.pod_name  # which pod answered: shows the load balancing at work
    await websocket.accept()
    await websocket.send_text(f"connected to {name}")
    try:
        # `await` hands the event loop to other sockets while this one waits for a message,
        # like an async iterator over a socket's messages in Node.
        while True:
            msg = await websocket.receive_text()
            await websocket.send_text(f"[{name}] echo: {msg}")
    except WebSocketDisconnect:
        pass  # the client went away: nothing to clean up
