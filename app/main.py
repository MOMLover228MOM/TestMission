from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router
from app.core.db import engine


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await engine.dispose()


app = FastAPI(
    title="Payment Processing Service",
    version="1.0.0",
    description="Asynchronous payment processing with Outbox pattern, RabbitMQ, retries and DLQ.",
    lifespan=lifespan,
)

app.include_router(router)


@app.get("/health", tags=["health"])
async def health() -> dict:
    return {"status": "ok"}
