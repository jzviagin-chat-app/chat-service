"""The gateway's fixed names (gateway/protocol.py, docs/GATEWAY.md §1)."""

from chat_service.gateway import protocol
from chat_service.gateway.protocol import Error


def test_every_error_code_has_a_short_message() -> None:
    codes = {value for name, value in vars(Error).items() if not name.startswith("_")}
    assert codes == set(protocol.MESSAGES)
    for message in protocol.MESSAGES.values():
        assert 0 < len(message) <= 80


def test_an_error_frame() -> None:
    assert protocol.error(Error.RATE_LIMITED) == {
        "type": "error",
        "error": "rate_limited",
        "message": "too many frames",
    }
    assert protocol.error(Error.UNAVAILABLE, {"type": "send", "ref": 4}) == {
        "type": "error",
        "error": "unavailable",
        "message": "try again later",
        "ref": 4,
    }
