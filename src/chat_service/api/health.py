"""Health check (infrastructure, not a feature): the Kubernetes probes in k8s/chat.yaml use it."""

from fastapi import APIRouter

from chat_service.config import get_settings

router = APIRouter(tags=["health"])


@router.get("/healthz")
async def healthz() -> dict[str, str | bool]:
    s = get_settings()
    return {"ok": True, "service": s.service_name, "instance": s.pod_name}
