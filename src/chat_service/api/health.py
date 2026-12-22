"""Health checks (infrastructure, not a feature): the Kubernetes probes in k8s/chat.yaml use them.

/livez     liveness: always 200. Nothing the chat module, Redis or Cassandra does should make
           Kubernetes restart the pod (a restart would not bring them back).
/healthz   startup and readiness: 503 while the chat module reports unhealthy (before its first
           Cassandra connection, docs/CHAT.md §3); the readiness probe then keeps the pod out of the
           Service. The app answers neither before startup is done (Redis, docs/GATEWAY.md R9.1).
"""

from fastapi import APIRouter, Request, Response

from chat_service.config import get_settings

router = APIRouter(tags=["health"])


@router.get("/livez")
async def livez() -> dict[str, bool]:
    return {"ok": True}


@router.get("/healthz")
async def healthz(request: Request, response: Response) -> dict[str, str | bool]:
    s = get_settings()
    ok = bool(request.app.state.chat_healthy())
    if not ok:
        response.status_code = 503
    return {"ok": ok, "service": s.service_name, "instance": s.pod_name}
