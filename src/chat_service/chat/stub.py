"""Stand-in for the chat module until messaging is built (docs/GATEWAY.md §3).

`send` frames are answered "unavailable" (the app keeps the message in its outbox and retries
later, as it would during a real chat outage); every other frame gets no answer.
"""

from typing import Any


class ChatStub:
    async def handle(self, envelope: dict[str, Any]) -> list[dict[str, Any]]:
        frame = envelope["frame"]
        if frame.get("type") != "send":
            return []
        reply: dict[str, Any] = {"type": "error", "error": "unavailable"}
        if "ref" in frame:
            reply["ref"] = frame["ref"]
        return [reply]

    def healthy(self) -> bool:
        return True
