"""Settings defaults (config.py)."""

import socket

import pytest
from pydantic import ValidationError

from chat_service.config import get_settings


def test_defaults(settings_env: pytest.MonkeyPatch) -> None:
    s = get_settings()
    assert s.service_name == "chat-service"
    assert s.environment == "prod"  # a forgotten ENVIRONMENT never turns on dev features
    assert s.log_level == "INFO"
    assert s.pod_name == socket.gethostname()  # outside Kubernetes: the machine's name
    assert s.instance is None


def test_values_come_from_env_vars(settings_env: pytest.MonkeyPatch) -> None:
    settings_env.setenv("ENVIRONMENT", "dev")
    settings_env.setenv("LOG_LEVEL", "DEBUG")
    settings_env.setenv("POD_NAME", "chat-7d9f-abcde")
    s = get_settings()
    assert (s.environment, s.log_level, s.pod_name) == ("dev", "DEBUG", "chat-7d9f-abcde")


def test_an_unknown_environment_is_refused(settings_env: pytest.MonkeyPatch) -> None:
    settings_env.setenv("ENVIRONMENT", "staging")
    with pytest.raises(ValidationError):
        get_settings()
