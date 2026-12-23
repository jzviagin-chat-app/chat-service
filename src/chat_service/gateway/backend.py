"""The chat backend: the only way the gateway talks to chat (docs/GATEWAY.md §3).

The gateway treats chat as a separate service already. Today main.py plugs in the in-pod chat
module; later this becomes a network client to a chat service, and nothing else in gateway/ has to
change. A Protocol (≈ a TypeScript interface): anything with these two methods fits, without
importing or inheriting anything, so gateway/ and chat/ still never import each other.
"""

from typing import Any, Protocol


class ChatBackend(Protocol):
    async def handle(self, envelope: dict[str, Any]) -> list[dict[str, Any]]:
        """One forwarded frame (the envelope of docs/GATEWAY.md §3) -> the frames to send back."""
        ...

    def available(self) -> bool:
        """Can chat serve requests right now? A plain read, called every second (R7.4, R7.6)."""
        ...
