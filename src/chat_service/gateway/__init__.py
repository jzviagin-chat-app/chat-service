"""The gateway: chat-service's socket layer (docs/GATEWAY.md, PLAN.md §4.1).

It holds the devices' WebSockets, checks their tokens, keeps the registry in Redis and forwards each
device's frames to the chat backend (backend.py), one at a time. It never imports
`chat_service.chat`: the two talk only through the backend interface and the JSON-shaped dicts
written down in docs/GATEWAY.md, so the gateway can later become its own service without untangling
shared code.
"""
