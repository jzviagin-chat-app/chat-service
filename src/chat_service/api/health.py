"""Health checks (infrastructure, not a feature): the Kubernetes probes in k8s/chat.yaml use them
(docs/GATEWAY.md R7.4).

/livez     liveness and startup: 200 once the app has started (uvicorn answers nothing before
           startup is done: Redis and the first revoked scan). Never depends on chat, Redis or
           Cassandra: a restart would not bring them back.
/healthz   readiness only: 200 while the gateway is ready (started, and the chat backend available
           right now), else 503: the readiness probe then takes the pod out of the Service, so new
           connections go to other pods.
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
    ok = bool(request.app.state.ready())
    if not ok:
        response.status_code = 503
    return {"ok": ok, "service": s.service_name, "instance": s.pod_name}
