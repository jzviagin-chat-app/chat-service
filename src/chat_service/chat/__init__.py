"""The chat module: conversations, messages and their fan-out to device inboxes; delivery and sync
later (docs/CHAT.md, PLAN.md §4).

It never imports `chat_service.gateway`: it receives the envelopes written down in
docs/GATEWAY.md §3 as plain dicts and answers with plain dicts.
"""
