"""The 1:1 conversation id (docs/CHAT.md R1). PERMANENT: if a test here fails, the formula changed
and existing conversations would get new ids. Fix the code, never the expected values."""

import hashlib
import uuid

from chat_service.chat.conversation_id import DIRECT_NAMESPACE, direct_conversation_id

A = uuid.UUID("0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f")
B = uuid.UUID("0193f0a2-1111-7222-9333-444455556666")  # B < A
# Fixed test vectors (also checked against `openssl dgst -sha256` when they were made).
A_B = uuid.UUID("07c0b21b-5aeb-824d-b754-6b846faa45d7")
A_A = uuid.UUID("f2d973f0-dad7-8fb7-aef6-0c3929d7aa68")


def by_hand(name: str) -> uuid.UUID:
    """The formula written out again, independently of the code: SHA-256 over the namespace's 16
    bytes + the UTF-8 name, the first 128 bits, version 8, variant 10."""
    namespace = bytes.fromhex("0045266c9a8742c3b43e7fab865881c3")
    value = int.from_bytes(hashlib.sha256(namespace + name.encode("utf-8")).digest()[:16])
    value &= ~(0xF << 76)  # the version nibble: bits 76-79 (high half of byte 6)
    value |= 0x8 << 76
    value &= ~(0b11 << 62)  # the variant: bits 62-63 (top of byte 8)
    value |= 0b10 << 62
    return uuid.UUID(int=value)


def test_the_namespace_never_changes() -> None:
    assert str(DIRECT_NAMESPACE) == "0045266c-9a87-42c3-b43e-7fab865881c3"


def test_the_test_vector() -> None:
    assert direct_conversation_id(A, B) == A_B
    assert by_hand(f"{B}:{A}") == A_B  # lower first


def test_either_order_gives_the_same_id() -> None:
    assert direct_conversation_id(B, A) == direct_conversation_id(A, B)


def test_a_chat_with_yourself() -> None:
    assert direct_conversation_id(A, A) == A_A
    assert by_hand(f"{A}:{A}") == A_A


def test_version_8_and_the_rfc_9562_variant() -> None:
    conv_id = direct_conversation_id(A, B)
    assert conv_id.version == 8
    assert conv_id.variant == uuid.RFC_4122  # the same "10" variant bits as RFC 9562


def test_ids_are_sorted_by_value_and_written_in_lowercase() -> None:
    # The upper-case spelling of an id is the same UUID, so the same conversation.
    upper = uuid.UUID(str(A).upper())
    assert direct_conversation_id(upper, B) == A_B
    # Sorted by value: 0x0f... < 0xf0... although the ids differ only in their first byte.
    low = uuid.UUID("0f000000-0000-7000-8000-000000000000")
    high = uuid.UUID("f0000000-0000-7000-8000-000000000000")
    assert direct_conversation_id(high, low) == by_hand(f"{low}:{high}")


def test_different_pairs_get_different_ids() -> None:
    assert (
        len(
            {
                direct_conversation_id(A, B),
                direct_conversation_id(A, A),
                direct_conversation_id(B, B),
            }
        )
        == 3
    )
