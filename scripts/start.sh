#!/bin/sh
# Entrypoint: `start.sh api` | `start.sh worker` | `start.sh migrate`
set -eu
case "${1:-api}" in
  migrate)
    exec alembic upgrade head ;;
  worker)
    exec python -m hookrelay.worker ;;
  api)
    if [ "${MIGRATE_ON_START:-0}" = "1" ]; then alembic upgrade head; fi
    exec uvicorn hookrelay.main:app --host 0.0.0.0 --port "${PORT:-8000}" \
      --workers "${WEB_CONCURRENCY:-2}" --proxy-headers --forwarded-allow-ips='*' \
      --timeout-graceful-shutdown 20 ;;
  *)
    echo "usage: start.sh api|worker|migrate" >&2; exit 64 ;;
esac
