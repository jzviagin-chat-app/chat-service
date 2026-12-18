# chat-service

The real-time messaging service of the chat system: phones keep one WebSocket to it and send and receive
messages through it. The design (gateway, per-device inboxes, Cassandra tables, Redis registry) is in
chat-infra: `docs/PLAN.md` section 4 and `docs/ARCHITECTURE.md` section 5.

**Current state: a skeleton.** Same stack and layout as
[auth-service](https://github.com/jzviagin-chat-app/auth-service): settings, JSON logs, `GET /healthz`, and
a placeholder WebSocket echo at `/ws` (it greets you with the pod's name, then echoes every message; it
proves the ingress and the load balancing). The real socket, the gateway, replaces it next.

## Stack

Python 3.14, [uv](https://docs.astral.sh/uv/) (like npm + nvm in one: `pyproject.toml` is the
`package.json`, `uv.lock` the lockfile), async FastAPI on uvicorn, Pydantic v2 settings.
Checks: ruff (lint + format, like eslint + prettier), mypy strict (like `tsc --strict`), pytest.

## Layout

```
src/chat_service/
  main.py          app factory: logging, routes, startup/shutdown (lifespan)
  config.py        settings from env vars (ENVIRONMENT, LOG_LEVEL, POD_NAME, ...)
  api/             routes only: health.py (/healthz), echo.py (placeholder /ws)
  core/            plumbing: logging.py (one JSON object per line on stdout)
tests/             pytest; conftest.py holds the shared fixtures
```
Planned next to `api/` and `core/`: `gateway/` (sockets, token check, registry) and `chat/` (numbering,
inbox writes, sync). They never import each other (PLAN.md §4.1).

## Run locally (Mac)

```bash
cd "$(git rev-parse --show-toplevel)"
uv sync                                    # creates .venv with exactly what uv.lock says
cp .env.example .env                       # optional: ENVIRONMENT=dev turns on /docs
uv run uvicorn chat_service.main:app --reload --port 8002
```
Port 8002 so it can run next to auth-service. Then:
```bash
curl localhost:8002/healthz
npx wscat -c ws://localhost:8002/ws        # type a message, get it echoed back
```

## Everyday commands (Mac)

Run all of these before every commit (CI runs the same ones):
```bash
cd "$(git rev-parse --show-toplevel)"
uv run ruff check .            # lint
uv run ruff format --check .   # formatting (`uv run ruff format .` fixes it)
uv run mypy                    # types
uv run pytest                  # unit tests
```
Add a dependency: `uv add <package>` (or `uv add --dev <package>` for tools). Commit `uv.lock` with it.

## Settings

All from env vars (a local `.env` file in development); see `src/chat_service/config.py`.

| Variable | Default | Meaning |
|---|---|---|
| `ENVIRONMENT` | `prod` | `dev` turns on the interactive API docs at `/docs` |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `POD_NAME` | the machine's hostname | written as `pod` in every log line; set by `k8s/chat.yaml` |
| `INSTANCE` | unset (= `POD_NAME`) | placeholder only: the echo socket's greeting text |

## How deploys work

`.github/workflows/build-deploy.yml`:

| Event | What happens |
|---|---|
| Pull request | Lint, format check, types, tests, then builds the image (nothing is pushed or deployed) |
| Push to `main` | The same checks → builds the Arm image → pushes `ghcr.io/jzviagin-chat-app/chat-service:sha-<commit>` → opens/updates the PR **"Deploy chat-service sha-…"** in chat-infra (branch `deploy/chat-service`, bumps `k8s/chat.yaml`) |

Merging that PR in chat-infra deploys it: Argo CD rolls the new image out within ~3 minutes.
There's always at most one open deploy PR; each new push to main updates it to the latest build.

The image (`Dockerfile`): built with uv in a first stage, then only Python + the virtualenv + our code,
running as a non-root user. uvicorn trusts `X-Forwarded-For` only from the k3s pod network
(`10.42.0.0/16`, where the HAProxy ingress runs), so clients can't fake their IP.

### The pipeline's token

The deploy job opens the PR in chat-infra with the repo secret `INFRA_REPO_TOKEN`: a fine-grained personal
access token, resource owner `jzviagin-chat-app`, access to `chat-infra` only, permissions **Contents** and
**Pull requests**: Read and write. When it expires the deploy job fails: create a new one (GitHub → your
profile → Settings → Developer settings → Fine-grained personal access tokens) and replace the secret
(chat-service → Settings → Secrets and variables → Actions). It's a write credential: revoke it on GitHub if
it ever leaks.

## Notes

- **Arm builds:** the workflow uses GitHub's `ubuntu-24.04-arm` runners (free for public repos), so the
  image is native arm64 like the Oracle Ampere VMs.
- The ghcr package `chat-service` must stay **public**: the cluster pulls images without credentials.
