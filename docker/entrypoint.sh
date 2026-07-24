#!/usr/bin/env bash
set -euo pipefail

# Первый аргумент выбирает роль:
#   api      — миграции, затем FastAPI
#   consumer — дождаться схему, затем воркер (consumer + outbox relay)

ROLE="${1:-api}"

wait_for_schema() {
  echo "[entrypoint] жду таблицу payments..."
  for _ in $(seq 1 60); do
    if python -c "
import asyncio, sys
from sqlalchemy import text
from app.core.db import engine
async def check():
    try:
        async with engine.connect() as c:
            await c.execute(text('select 1 from payments limit 1'))
    except Exception:
        return 1
    return 0
sys.exit(asyncio.run(check()))
" 2>/dev/null; then
      echo "[entrypoint] схема готова"
      return 0
    fi
    sleep 2
  done
  echo "[entrypoint] не дождался схему" >&2
  exit 1
}

case "$ROLE" in
  api)
    alembic upgrade head
    exec uvicorn app.main:app --host 0.0.0.0 --port 8000
    ;;
  consumer)
    wait_for_schema
    exec python -m app.workers.main
    ;;
  *)
    echo "[entrypoint] неизвестная роль: $ROLE" >&2
    exit 1
    ;;
esac
