# syntax=docker/dockerfile:1.7
# ---- build stage: compile wheels (needs no compiler at runtime) ----------------
FROM python:3.15-slim AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /src
COPY pyproject.toml README.md ./
COPY hookrelay ./hookrelay
RUN pip wheel --wheel-dir /wheels .

# ---- runtime stage: small image, non-root user ------------------------------------
FROM python:3.15-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PORT=8000
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY --from=build /wheels /wheels
RUN pip install --no-index --find-links=/wheels hookrelay && rm -rf /wheels
COPY alembic.ini ./
COPY migrations ./migrations
COPY scripts/start.sh ./start.sh
USER app
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s --start-period=20s CMD python -c "import os,urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.environ.get(\"PORT\",\"8000\")}/healthz', timeout=2)"
CMD ["sh", "./start.sh", "api"]
