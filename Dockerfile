# syntax=docker/dockerfile:1

# --- Build stage ---
FROM python:3.12-slim AS build
WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN --mount=type=bind,source=requirements.txt,target=requirements.txt \
    --mount=type=cache,target=/root/.cache/pip \
    pip install --no-compile -r requirements.txt

# --- Runtime stage ---
FROM python:3.12-slim AS runtime
WORKDIR /app

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    apt-get update && \
    apt-get install -y --no-install-recommends tzdata

RUN addgroup --system --gid 1001 appgroup && \
    adduser --system --uid 1001 --ingroup appgroup appuser && \
    install -d -o 1001 -g 1001 /app/data

COPY --from=build --link --chown=1001:1001 /opt/venv /opt/venv
COPY --link --chown=1001:1001 src /app/src

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONPATH="/app/src" \
    PYTHONUNBUFFERED=1 \
    TZ="Asia/Jakarta" \
    MJKN_CONFIG_PATH="/app/config.json"

USER appuser
EXPOSE 5105

LABEL org.opencontainers.image.title="Khanza HMS Mobile JKN Service" \
      org.opencontainers.image.description="Headless Mobile JKN Antrean RS sync service & FastAPI dashboard"

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import urllib.request, sys; r = urllib.request.urlopen('http://127.0.0.1:5105/health', timeout=3); sys.exit(0 if r.status == 200 else 1)"]

ENTRYPOINT ["python", "-m", "uvicorn", "mobilejkn.web.app:app", "--host", "0.0.0.0", "--port", "5105", "--workers", "1", "--timeout-graceful-shutdown", "5"]
