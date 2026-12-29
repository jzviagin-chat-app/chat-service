"""Settings, read from environment variables (and from a local `.env` file in development).

Every field maps to an env var with the same name in upper case: `pod_name` <- POD_NAME.
Pydantic validates the types at startup, so a bad value fails fast instead of mid-request
(like validating `process.env` with zod once at boot in Node).

The gateway's timers and limits are settings too (docs/GATEWAY.md names each one), so the tests can
shorten them; the defaults are the production values.
"""

import socket
from functools import lru_cache
from typing import Annotated, Literal

from pydantic import (
    Field,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    SecretStr,
    StringConstraints,
    ValidationError,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

# auth-service's lifetime for revoked:device:<id> keys (ARCHITECTURE.md §5.1): 17 min.
REVOKED_TTL_SECONDS = 1020

# A Redis URL: redis:// or rediss:// (TLS) and something after it. An empty value is refused here,
# with a message naming the variable, instead of failing later inside redis-py.
RedisUrl = Annotated[str, StringConstraints(pattern=r"^rediss?://.+")]
# A value that must not be empty (after trimming spaces).
NonEmpty = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "chat-service"
    # "prod" by default, so a forgotten setting never exposes dev-only features (like /docs).
    environment: Literal["dev", "prod"] = "prod"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    # Set by Kubernetes (k8s/chat.yaml in chat-infra) to the pod's name. Outside the cluster the
    # machine's hostname, so local log lines still say where they came from. It is also the
    # gateway's id: the value of conn:<device_id> and the name of its channel gateway:<id>.
    pod_name: str = Field(default_factory=socket.gethostname)
    # Where traces go (core/tracing.py): http://alloy.observability.svc:4317 in the cluster (OTLP
    # over gRPC). The standard OpenTelemetry variable name. Unset -> no tracing.
    otel_exporter_otlp_endpoint: str | None = None
    # Prometheus metrics, on their own port: 8000 is public through the ingress, 9100 isn't.
    metrics_port: int = Field(default=9100, ge=0, le=65535)  # 0 = any free port (tests)

    # REQUIRED. The Redis db shared with auth-service (redis://redis:6379/2 in the cluster): the
    # registry conn:<device_id>, the holder channels, auth's revoked:device:<id> keys.
    shared_redis_url: RedisUrl
    redis_timeout_seconds: PositiveFloat = 0.5  # per call: a dead or hung Redis fails fast
    breaker_failure_threshold: PositiveInt = 3  # failed Redis calls in a row: RedisManager opens
    redis_startup_timeout_seconds: PositiveFloat = 60.0  # NetworkPolicy delay for a new pod

    # ---- access tokens (issued by auth-service, ARCHITECTURE.md §5.1) ----
    jwks_url: str = "http://auth:8000/auth/.well-known/jwks.json"
    jwt_issuer: str = "auth-service"
    token_leeway_seconds: NonNegativeInt = 30  # clock differences between machines (same as auth)
    jwks_cache_seconds: PositiveFloat = 300.0  # auth serves the JWKS with max-age=300
    jwks_refetch_min_seconds: PositiveFloat = 30.0  # at most one fetch per 30 s per pod
    jwks_timeout_seconds: PositiveFloat = 3.0

    # ---- gateway timers and limits (docs/GATEWAY.md) ----
    auth_timeout_seconds: PositiveFloat = 5.0  # first `auth` frame due within this
    max_unauthenticated: PositiveInt = 1000  # sockets per pod still waiting for their `auth`
    conn_ttl_seconds: PositiveInt = 90  # conn:<device_id> expiry; the heartbeat refreshes it
    # The gateway's conn: heartbeat and the RedisManager's probe. 10 s: a silently dead pub/sub
    # connection is found within ~20 s (the next probe round checks the probe, R8.5).
    heartbeat_interval_seconds: PositiveFloat = 10.0
    # In outage mode / while the RedisManager is open (also its pub/sub reconnect interval)...
    outage_heartbeat_interval_seconds: PositiveFloat = 3.0
    # ...and for this long after it ended, so sockets that joined during the closing round get
    # their conn: key within seconds (their own write was skipped while Redis was unavailable).
    recovery_fast_heartbeat_seconds: PositiveFloat = 30.0
    revoked_check_interval_seconds: PositiveFloat = 60.0  # the one-MGET check of all sockets
    # The SCAN of every revoked:device:* key into the local revoked list (R4.5). Must be shorter
    # than the keys' 17 min lifetime, or a revocation could expire before any scan saw it.
    revoked_scan_interval_seconds: PositiveFloat = 300.0
    renewal_grace_seconds: PositiveFloat = 30.0  # after auth_required, until close 4003
    rate_limit_per_second: PositiveFloat = 20.0
    rate_limit_burst: PositiveInt = 40
    rate_limit_max_refusals: PositiveInt = 10  # in a row -> close 4007
    max_frame_bytes_unauthenticated: PositiveInt = 16 * 1024
    max_frame_bytes: PositiveInt = 520 * 1024  # a send: 512 KiB of base64 payload + 8 KiB
    handler_timeout_seconds: PositiveFloat = 10.0  # the chat module's answer to one frame
    # A send from a background loop (resync, signed_out, replaced) that hasn't finished by then:
    # the phone stopped reading, the socket is dropped (R2.5).
    background_send_timeout_seconds: PositiveFloat = 5.0
    # During a Redis outage revoked devices can't be seen: frames are forwarded only for tokens
    # issued less than this long ago (an honest app renews; a revoked device can't get a token).
    outage_token_max_age: PositiveFloat = 120.0
    # Chat down (R7.6): the chat backend's available() is checked this often; unavailable this long
    # in a row closes every socket with 1013 and refuses new ones until it is available again.
    chat_check_interval_seconds: PositiveFloat = 1.0
    chat_unavailable_grace_seconds: PositiveFloat = 10.0

    # ---- Cassandra (the chat module's data, docs/CHAT.md C1) ----
    # Contact points, comma-separated; the driver finds the other nodes itself.
    cassandra_hosts: NonEmpty = "cassandra.chat-db.svc.cluster.local"
    cassandra_port: int = Field(default=9042, ge=1, le=65535)
    cassandra_keyspace: NonEmpty = "chat"
    # Both or neither (checked below): the cluster has password login (Secret chat-db); the local
    # Cassandra from compose.yaml has none. SecretStr: never printed in logs or errors.
    cassandra_username: str | None = None
    cassandra_password: SecretStr | None = None
    cassandra_timeout_seconds: PositiveFloat = 2.0  # per query: under the 10 s handler timeout
    cassandra_failure_threshold: PositiveInt = 3  # failed calls in a row: the manager opens
    cassandra_connect_retry_seconds: PositiveFloat = 2.0  # first connection, until it succeeds
    cassandra_probe_interval_seconds: PositiveFloat = 10.0
    cassandra_outage_probe_interval_seconds: PositiveFloat = 1.0  # while open: recovery in ~3 s

    # ---- auth-service's internal API (ARCHITECTURE.md §5.4) ----
    auth_internal_url: NonEmpty = "http://auth:8000"
    # REQUIRED. The password chat-service sends in X-Internal-Token (Secret internal-api, key
    # CHAT_SENDS). Without it every user check would fail with 401.
    internal_api_token: SecretStr
    auth_internal_timeout_seconds: PositiveFloat = 2.0

    @property
    def cassandra_host_list(self) -> list[str]:
        return [host.strip() for host in self.cassandra_hosts.split(",") if host.strip()]

    @model_validator(mode="after")
    def _internal_api_token_not_empty(self) -> Settings:
        if not self.internal_api_token.get_secret_value().strip():
            raise ValueError("INTERNAL_API_TOKEN must not be empty")
        return self

    @model_validator(mode="after")
    def _cassandra_settings(self) -> Settings:
        if not self.cassandra_host_list:
            raise ValueError("CASSANDRA_HOSTS must name at least one host")
        if (self.cassandra_username is None) != (self.cassandra_password is None):
            raise ValueError("set both CASSANDRA_USERNAME and CASSANDRA_PASSWORD, or neither")
        return self

    @model_validator(mode="after")
    def _scan_before_revoked_keys_expire(self) -> Settings:
        if self.revoked_scan_interval_seconds >= REVOKED_TTL_SECONDS:
            raise ValueError(
                f"REVOKED_SCAN_INTERVAL_SECONDS must be below {REVOKED_TTL_SECONDS} (the lifetime "
                "of auth-service's revoked:device keys)"
            )
        return self


class MissingSettings(RuntimeError):
    """Raised at startup when a required setting is missing or invalid: the service won't start."""


@lru_cache
def get_settings() -> Settings:
    """One Settings object per process (read once, reused everywhere). Missing or invalid settings
    stop the process with a short message naming the env vars, never their values."""
    try:
        return Settings()
    except ValidationError as e:
        problems = sorted(
            {f"{'.'.join(str(p) for p in err['loc']).upper()} ({err['msg']})" for err in e.errors()}
        )
        raise MissingSettings("Missing or invalid settings: " + "; ".join(problems)) from None
