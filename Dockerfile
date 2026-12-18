# ---- build stage: install dependencies into /app/.venv with uv ----
FROM python:3.14-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.0 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /app

# Dependencies first (cached layer: only rebuilt when pyproject.toml / uv.lock change)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Then our code
COPY README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev

# ---- runtime stage: just Python + the venv + our code, running as a non-root user ----
FROM python:3.14-slim
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build /app /app
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1
USER app
EXPOSE 8000
# --proxy-headers: take the client's IP from X-Forwarded-For, but only when the request comes from
# the k3s pod network (10.42.0.0/16), where the HAProxy ingress runs. Trusting "*" would let
# clients fake their IP by sending the header themselves.
CMD ["uvicorn", "chat_service.main:app", "--host", "0.0.0.0", "--port", "8000", \
     "--proxy-headers", "--forwarded-allow-ips", "10.42.0.0/16", "--no-server-header"]
