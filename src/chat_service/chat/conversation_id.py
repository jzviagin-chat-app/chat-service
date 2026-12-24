"""The id of a 1:1 conversation, computed from its two users (docs/CHAT.md R1).

PERMANENT: ids are stored in Cassandra and on phones. Never change the namespace or the formula,
or the same two people would get a second conversation.

Why computed: the same pair always gets the same id, in either order, so creating a conversation
needs no lookup table, and two parallel creates write the same rows.
"""

import hashlib
import uuid

# Fixed for 1:1 conversations (ARCHITECTURE.md §5.6). Never change it.
DIRECT_NAMESPACE = uuid.UUID("0045266c-9a87-42c3-b43e-7fab865881c3")


def direct_conversation_id(a: uuid.UUID, b: uuid.UUID) -> uuid.UUID:
    """UUIDv8 from SHA-256(namespace bytes + "<lower>:<higher>"), the two ids sorted as UUIDs
    (by value) in canonical lowercase text. A chat with yourself: "<id>:<id>"."""
    lower, higher = sorted((a, b))
    name = f"{lower}:{higher}".encode()  # str(UUID) is the canonical lowercase form
    digest = bytearray(hashlib.sha256(DIRECT_NAMESPACE.bytes + name).digest()[:16])
    digest[6] = (digest[6] & 0x0F) | 0x80  # version 8 (high 4 bits of byte 6)
    digest[8] = (digest[8] & 0x3F) | 0x80  # RFC 9562 variant (high 2 bits of byte 8 = 10)
    return uuid.UUID(bytes=bytes(digest))
