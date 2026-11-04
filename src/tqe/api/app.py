"""FastAPI application factory and middleware configuration."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from tqe.api.deps import close_dependencies
from tqe.api.routes import dlq, health, jobs, queues, stats, workers
from tqe.persistence.db import reset_engine

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage startup and shutdown lifecycles."""
    logger.info("Initializing TQE API server...")
    yield
    logger.info("Shutting down TQE API server...")
    await close_dependencies()
    await reset_engine()


def create_app() -> FastAPI:
    """Create and configure FastAPI application."""
    app = FastAPI(
        title="TQE - Distributed Task Queue Engine API",
        description=(
            "High-throughput, priority-scheduled, fault-tolerant distributed task queue engine "
            "built on Redis atomic Lua scripts and PostgreSQL durable event persistence."
        ),
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    # CORS configuration
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Standard error handlers
    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "detail": exc.detail,
                "error_code": f"HTTP_{exc.status_code}",
            },
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={
                "detail": exc.errors(),
                "error_code": "VALIDATION_ERROR",
            },
        )

    # Health probes at root
    app.include_router(health.router)

    # Versioned API routes under /api/v1
    api_v1 = FastAPI()
    api_v1.include_router(jobs.router)
    api_v1.include_router(queues.router)
    api_v1.include_router(workers.router)
    api_v1.include_router(dlq.router)
    api_v1.include_router(stats.router)

    app.mount("/api/v1", api_v1)
    app.mount("/v1", api_v1)

    return app


app = create_app()
