"""Settings (config.py): defaults, env vars, the required SHARED_REDIS_URL."""

import socket

import pytest

from chat_service.config import MissingSettings, get_settings


def test_defaults(settings_env: pytest.MonkeyPatch) -> None:
    s = get_settings()
    assert s.service_name == "chat-service"
    assert s.environment == "prod"  # a forgotten ENVIRONMENT never turns on dev features
    assert s.log_level == "INFO"
    assert s.pod_name == socket.gethostname()  # outside Kubernetes: the machine's name
    assert s.jwks_url == "http://auth:8000/auth/.well-known/jwks.json"
    assert s.otel_exporter_otlp_endpoint is None
    # The production values of docs/GATEWAY.md.
    assert (s.auth_timeout_seconds, s.max_unauthenticated) == (5, 1000)
    assert (s.conn_ttl_seconds, s.heartbeat_interval_seconds) == (90, 10)
    assert (s.revoked_check_interval_seconds, s.revoked_scan_interval_seconds) == (60, 300)
    assert (s.token_leeway_seconds, s.renewal_grace_seconds) == (30, 30)
    assert (s.jwks_cache_seconds, s.jwks_refetch_min_seconds) == (300, 30)
    assert (s.rate_limit_per_second, s.rate_limit_burst, s.rate_limit_max_refusals) == (20, 40, 10)
    assert (s.max_frame_bytes_unauthenticated, s.max_frame_bytes) == (16 * 1024, 64 * 1024)
    assert (s.handler_timeout_seconds, s.outage_token_max_age) == (10, 120)
    assert s.redis_startup_timeout_seconds == 60
    assert (s.redis_timeout_seconds, s.breaker_failure_threshold) == (0.5, 3)
    assert (s.outage_heartbeat_interval_seconds, s.recovery_fast_heartbeat_seconds) == (3, 30)


def test_values_come_from_env_vars(settings_env: pytest.MonkeyPatch) -> None:
    settings_env.setenv("ENVIRONMENT", "dev")
    settings_env.setenv("LOG_LEVEL", "DEBUG")
    settings_env.setenv("POD_NAME", "chat-7d9f-abcde")
    settings_env.setenv("OUTAGE_TOKEN_MAX_AGE", "5")
    s = get_settings()
    assert (s.environment, s.log_level, s.pod_name) == ("dev", "DEBUG", "chat-7d9f-abcde")
    assert s.outage_token_max_age == 5


def test_an_unknown_environment_is_refused(settings_env: pytest.MonkeyPatch) -> None:
    settings_env.setenv("ENVIRONMENT", "staging")
    with pytest.raises(MissingSettings, match="ENVIRONMENT"):
        get_settings()


@pytest.mark.parametrize("bad", [None, "", "localhost:6379", "http://redis:6379/2"])
def test_shared_redis_url_is_required(settings_env: pytest.MonkeyPatch, bad: str | None) -> None:
    if bad is None:
        settings_env.delenv("SHARED_REDIS_URL")
    else:
        settings_env.setenv("SHARED_REDIS_URL", bad)
    with pytest.raises(MissingSettings, match="SHARED_REDIS_URL") as e:
        get_settings()
    if bad:
        assert bad not in str(e.value)  # never the value: a URL may carry a password


def test_the_revoked_scan_runs_more_often_than_the_keys_expire(
    settings_env: pytest.MonkeyPatch,
) -> None:
    settings_env.setenv("REVOKED_SCAN_INTERVAL_SECONDS", "1020")  # the keys' 17 min lifetime
    with pytest.raises(MissingSettings, match="REVOKED_SCAN_INTERVAL_SECONDS"):
        get_settings()
    settings_env.setenv("REVOKED_SCAN_INTERVAL_SECONDS", "1019")
    get_settings.cache_clear()
    assert get_settings().revoked_scan_interval_seconds == 1019
