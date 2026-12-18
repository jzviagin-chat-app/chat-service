"""Health check (infrastructure, not a feature): the Kubernetes probes in k8s/chat.yaml use it.

503 while the chat module reports unhealthy: the readiness probe then takes the pod out of the
Service, and the liveness probe restarts it if it stays that way.
"""

from fastapi import APIRouter, Request, Response

from chat_service.config import get_settings

router = APIRouter(tags=["health"])


@router.get("/healthz")
async def healthz(request: Request, response: Response) -> dict[str, str | bool]:
    s = get_settings()
    ok = bool(request.app.state.chat_healthy())
    if not ok:
        response.status_code = 503
    return {"ok": ok, "service": s.service_name, "instance": s.pod_name}
