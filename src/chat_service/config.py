"""Settings, read from environment variables (and from a local `.env` file in development).

Every field maps to an env var with the same name in upper case: `pod_name` <- POD_NAME.
Pydantic validates the types at startup, so a bad value fails fast instead of mid-request
(like validating `process.env` with zod once at boot in Node).
"""

import socket
from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "chat-service"
    # "prod" by default, so a forgotten setting never exposes dev-only features (like /docs).
    environment: Literal["dev", "prod"] = "prod"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    # Set by Kubernetes (k8s/chat.yaml in chat-infra) to the pod's name. Outside the cluster the
    # machine's hostname, so local log lines still say where they came from.
    pod_name: str = Field(default_factory=socket.gethostname)
    # Placeholder only (PR 2 removes it): the echo socket's greeting text. k8s/chat.yaml sets it to
    # "<pod> on <node>"; unset -> the pod name.
    instance: str | None = None


@lru_cache
def get_settings() -> Settings:
    """One Settings object per process (read once, reused everywhere)."""
    return Settings()
