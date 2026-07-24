#!/usr/bin/env bash
set -euo pipefail

# Entrypoint dispatches based on the first argument:
#   api      -> run migrations, then the FastAPI server
#   consumer -> wait for schema, then run the worker (consumer + outbox relay)

ROLE="${1:-api}"

wait_for_migrations() {
  # Consumer waits until the api container has applied migrations.
  echo "[entrypoint] waiting for 'payments' table..."
  for _ in $(seq 1 60); do
    if python -c "
import asyncio, sys
from sqlalchemy import text
from app.core.db import engine
async def check():
    try:
        async with engine.connect() as c:
            await c.execute(text('select 1 from payments limit 1'))
        return 0
    except Exception:
        return 1
sys.exit(asyncio.run(check()))
" 2>/dev/null; then
      echo "[entrypoint] schema is ready"
      return 0
    fi
    sleep 2
  done
  echo "[entrypoint] timed out waiting for schema" >&2
  exit 1
}

case "$ROLE" in
  api)
    echo "[entrypoint] applying database migrations..."
    alembic upgrade head
    echo "[entrypoint] starting API server..."
    exec uvicorn app.main:app --host 0.0.0.0 --port 8000
    ;;
  consumer)
    wait_for_migrations
    echo "[entrypoint] starting worker (consumer + outbox relay)..."
    exec python -m app.workers.main
    ;;
  *)
    echo "[entrypoint] unknown role: $ROLE" >&2
    exit 1
    ;;
esac
