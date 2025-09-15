"""
Main FastAPI application setup.
"""
import structlog
from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from contextlib import asynccontextmanager
from typing import Any, Dict
import time

from app.config import settings
from app.models import init_db
from app.api.routes import router
from app.api.middleware import (
    RateLimitMiddleware,
    LoggingMiddleware,
    AuthenticationMiddleware
)


logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager."""
    # Startup
    logger.info("api_starting")
    init_db()
    logger.info("database_initialized")
    yield
    # Shutdown
    logger.info("api_shutting_down")


# Create FastAPI application
app = FastAPI(
    title="Queue Microservice API",
    description="Robust queue management system with Celery",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json"
)


# Configure CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Add custom middleware
app.add_middleware(LoggingMiddleware)
app.add_middleware(
    RateLimitMiddleware,
    rate_limit=settings.api_rate_limit,
    period=settings.api_rate_limit_period
)
app.add_middleware(AuthenticationMiddleware, api_key=settings.api_key)


# Exception handlers
@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request: Request, exc: StarletteHTTPException):
    """Handle HTTP exceptions."""
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "message": exc.detail,
                "status_code": exc.status_code,
                "path": str(request.url.path),
                "method": request.method,
                "timestamp": time.time()
            }
        }
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """Handle validation errors."""
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={
            "error": {
                "message": "Validation Error",
                "details": exc.errors(),
                "body": exc.body,
                "path": str(request.url.path),
                "method": request.method,
                "timestamp": time.time()
            }
        }
    )


@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    """Handle general exceptions."""
    logger.error(
        "unhandled_exception",
        error=str(exc),
        path=str(request.url.path),
        method=request.method
    )
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": {
                "message": "Internal Server Error",
                "path": str(request.url.path),
                "method": request.method,
                "timestamp": time.time()
            }
        }
    )


# Health check endpoint
@app.get("/health", tags=["Health"])
async def health_check() -> Dict[str, Any]:
    """Health check endpoint."""
    return {
        "status": "healthy",
        "service": "queue-microservice",
        "version": "1.0.0",
        "timestamp": time.time()
    }


# Ready check endpoint
@app.get("/ready", tags=["Health"])
async def ready_check() -> Dict[str, Any]:
    """Readiness check endpoint."""
    # Check database connection
    try:
        from app.models import get_db_session
        with get_db_session() as session:
            session.execute("SELECT 1")
    except Exception as e:
        logger.error("readiness_check_failed", error=str(e))
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "not_ready",
                "error": "Database connection failed",
                "timestamp": time.time()
            }
        )

    return {
        "status": "ready",
        "service": "queue-microservice",
        "timestamp": time.time()
    }


# Include API routes
app.include_router(router, prefix="/api/v1")