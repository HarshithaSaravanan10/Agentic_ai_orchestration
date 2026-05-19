import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager

from api.routes import router as api_router, manual_batcher, dispatch_batch
from utils.config import settings
from utils.logger import setup_logger
from queues.worker import start_workers, stop_workers

# Initialize Logger
logger = setup_logger("main")

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manages the application lifecycle events (Startup and Shutdown).
    Starts the manual aggregation batcher loop and the in-process worker loops on startup.
    """
    logger.info("Initializing FastAPI service integrations...")
    
    # 1. Start the in-process worker pool (concurrency=4)
    await start_workers(concurrency=4)
    
    # 2. Start the custom manual batcher background aggregation loop
    if settings.BATCH_ENABLED:
        await manual_batcher.start(dispatch_callback=dispatch_batch)
    else:
        logger.info("Manual aggregation batcher is disabled. Tasks will bypass batching.")
        
    yield  # Application runs here
    
    # Shutdown logic
    logger.info("Service shutting down. Performing graceful cleanups...")
    if settings.BATCH_ENABLED:
        await manual_batcher.stop()
    
    # Stop background worker pool
    await stop_workers()
    logger.info("Cleanup complete. Service offline.")

app = FastAPI(
    title="Antigravity Agentic AI System",
    description="A complete, production-grade distributed multi-agent system running on FastAPI, Asyncio, and SQLite.",
    version="1.0.0",
    lifespan=lifespan
)

# Enable CORS for cross-origin developer dashboard integrations
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register API Router
app.include_router(api_router)

if __name__ == "__main__":
    logger.info(f"Starting server on {settings.HOST}:{settings.PORT}")
    uvicorn.run(
        "main:app",
        host=settings.HOST,
        port=settings.PORT,
        reload=True,
        log_level=settings.LOG_LEVEL.lower()
    )
