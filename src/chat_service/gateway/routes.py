"""The WebSocket route. Everything else about the socket is in connection.py and hub.py."""

from fastapi import APIRouter, WebSocket

router = APIRouter()


@router.websocket("/ws")
async def websocket(websocket: WebSocket) -> None:
    # The Gateway is created in main.lifespan (it needs Redis) and kept on app.state.
    await websocket.app.state.gateway.serve(websocket)
