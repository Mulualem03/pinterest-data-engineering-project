"""
Pinterest Data Engineering API - Main Application
FastAPI application that serves as the entry point for the Pinterest data pipeline API.
"""
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import uvicorn
import sys
from pathlib import Path
import time

# Add project root to Python path
project_root = Path(__file__).parent.parent.parent
sys.path.append(str(project_root))

from src.api.endpoints.v1.pinterest_endpoints import router as pinterest_router
from src.api.models.pinterest_models import APIResponse

# Initialize FastAPI app
app = FastAPI(
    title="Pinterest Data Engineering API",
    description="""
    A production-grade API that simulates Pinterest's data processing pipeline.
    
    This API demonstrates:
    - Real-time data ingestion through Kafka
    - Database integration with PostgreSQL
    - Professional API design patterns
    - Comprehensive error handling and monitoring
    
    Built for the Pinterest Data Engineering Project.
    """,
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Add request timing middleware
@app.middleware("http")
async def add_process_time_header(request: Request, call_next):
    """Add response time header to all requests."""
    start_time = time.time()
    response = await call_next(request)
    process_time = time.time() - start_time
    response.headers["X-Process-Time"] = str(process_time)
    return response

# Include routers
app.include_router(pinterest_router)

# Root endpoint
@app.get("/", response_model=APIResponse)
async def root():
    """Root endpoint with API information."""
    return APIResponse(
        status="online",
        message="Pinterest Data Engineering API is running",
        data={
            "version": "1.0.0",
            "docs": "/docs",
            "health": "/v1/pinterest/health",
            "endpoints": {
                "send_data": "POST /v1/pinterest/send_data",
                "get_data": "GET /v1/pinterest/get_data",
                "random_data": "GET /v1/pinterest/random_data",
                "health": "GET /v1/pinterest/health",
                "stats": "GET /v1/pinterest/stats"
            }
        }
    )

@app.get("/health", response_model=APIResponse)
async def app_health():
    """Quick health check endpoint."""
    return APIResponse(
        status="healthy",
        message="API is operational",
        data={"status": "up", "version": "1.0.0"}
    )

# Global exception handler
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """Handle unexpected exceptions gracefully."""
    return JSONResponse(
        status_code=500,
        content={
            "status": "error",
            "message": "An unexpected error occurred",
            "data": {"error_type": type(exc).__name__}
        }
    )

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
