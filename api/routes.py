import os
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, HTTPException, Depends
from fastapi.responses import HTMLResponse, FileResponse
from typing import Dict, Any, List
import asyncio

from models.schemas import TaskRequest, TaskResponse, TaskStatus
from utils.config import settings
from utils.logger import setup_logger
from orchestrator.orchestrator import orchestrator
from queues.state_store import state_store
from streaming.websocket_manager import manager
from batching.manual_batcher import ManualBatcher

# Initialize Logger
logger = setup_logger("api_routes")

router = APIRouter()

# Instantiate the global manual batcher
manual_batcher = ManualBatcher()

# Define the batch dispatch callback
async def dispatch_batch(batch: List[Dict[str, Any]]) -> None:
    """
    Callback function executed by the Manual Batcher when a batch of tasks is ready.
    Pushes all tasks in the batch to the Orchestrator for concurrent execution.
    """
    logger.info(f"Batcher Dispatch: Processing batch of {len(batch)} aggregated tasks.")
    for task_item in batch:
        task_id = task_item["task_id"]
        query = task_item["query"]
        logger.info(f"Batcher Dispatch: Launching queued task {task_id}")
        
        # Force state to PENDING in the graph and kick off in-process planner
        from queues.worker import execute_planner_task
        import time
        
        initial_graph = {
            "task_id": task_id,
            "original_query": query,
            "steps": [],
            "status": TaskStatus.PENDING,
            "created_at": time.time(),
            "completed_at": None,
            "final_response": None
        }
        state_store.set_task_graph(task_id, initial_graph)
        asyncio.create_task(execute_planner_task(task_id=task_id, query=query))

# ==============================================================================
# API ENDPOINTS
# ==============================================================================

@router.post("/task", response_model=TaskResponse)
async def create_task(request: TaskRequest):
    """
    Accepts a user request and schedules it for multi-step agentic execution.
    Supports routing through custom manual batching to optimize concurrency.
    """
    query = request.query.strip()
    if not query:
        raise HTTPException(status_code=400, detail="Query string cannot be empty.")

    # Check if manual batching is enabled and not bypassed by the client
    if settings.BATCH_ENABLED and not request.bypass_batching:
        import uuid
        import time
        
        task_id = f"task_{uuid.uuid4().hex[:12]}"
        
        # Save a "batched" status placeholder in Redis so client can inspect it
        batched_graph = {
            "task_id": task_id,
            "original_query": query,
            "steps": [],
            "status": TaskStatus.BATCHED,
            "created_at": time.time(),
            "completed_at": None,
            "final_response": None
        }
        state_store.set_task_graph(task_id, batched_graph)
        
        # Queue task into custom manual batcher
        await manual_batcher.add_task(task_id=task_id, query=query)
        
        return TaskResponse(
            task_id=task_id,
            status=TaskStatus.BATCHED,
            message="Task successfully added to the custom manual aggregation batch queue."
        )
    else:
        # Launch task immediately, bypassing manual batching
        task_id = await orchestrator.start_task(query=query)
        return TaskResponse(
            task_id=task_id,
            status=TaskStatus.PENDING,
            message="Task successfully dispatched for immediate execution."
        )

@router.get("/tasks", response_model=List[Dict[str, Any]])
async def get_all_tasks():
    """
    Lists all tasks executed on this platform with their graphs.
    """
    tasks = state_store.get_all_tasks()
    # Sort tasks by creation time descending
    return sorted(tasks, key=lambda x: x.get("created_at", 0), reverse=True)

@router.get("/tasks/{task_id}")
async def get_task_details(task_id: str):
    """
    Retrieves the complete task graph and results for a specific task.
    """
    graph = state_store.get_task_graph(task_id)
    if not graph:
        raise HTTPException(status_code=404, detail=f"Task graph for task ID {task_id} not found.")
    return graph

@router.get("/dlq", response_model=List[Dict[str, Any]])
async def get_dlq_tasks():
    """
    Retrieves all tasks routed to the Dead Letter Queue (DLQ) due to permanent failure.
    """
    return state_store.get_dlq_tasks()

@router.get("/health")
async def check_health():
    """
    Performs deep component health diagnostics (FastAPI, SQLite, In-Process Worker Pool, Gemini).
    """
    from queues import worker
    
    health_status = {
        "status": "healthy",
        "api_server": "online",
        "sqlite_state_store": "offline",
        "async_worker_pool": "offline",
        "queue_backlog_size": 0,
        "gemini_api": "offline"
    }
    
    # 1. Test SQLite State Store Connection
    try:
        tasks = state_store.get_all_tasks()
        health_status["sqlite_state_store"] = f"online ({len(tasks)} tasks tracked)"
    except Exception as e:
        logger.error(f"HealthCheck: SQLite state store offline: {e}")
        health_status["status"] = "degraded"
        
    # 2. Test In-process Asyncio Worker Pool
    try:
        if worker._workers_running:
            active_worker_count = len(worker._worker_tasks)
            health_status["async_worker_pool"] = f"online ({active_worker_count} active loops)"
            health_status["queue_backlog_size"] = worker.task_queue.qsize()
        else:
            health_status["async_worker_pool"] = "stopped"
            health_status["status"] = "degraded"
    except Exception as e:
        logger.error(f"HealthCheck: Async worker pool diagnostics failed: {e}")
        health_status["status"] = "degraded"

    # 3. Test Gemini Wrapper
    from utils.gemini_service import gemini_service
    if gemini_service.mock_mode:
        health_status["gemini_api"] = "running (Mock Mode Fallback enabled)"
    else:
        health_status["gemini_api"] = f"online (Active: {settings.GEMINI_MODEL})"
        
    return health_status

# ==============================================================================
# WEBSOCKET STREAMING ENDPOINT
# ==============================================================================

@router.websocket("/ws/{task_id}")
async def stream_task_progress(websocket: WebSocket, task_id: str):
    """
    Subscribes client to a task's progress event channel.
    Streams structured subtask status updates in real-time.
    """
    await manager.connect(websocket, task_id)
    
    # Check if task already exists and is finished. If so, push a historical load!
    # This prevents UI blanking on reload.
    graph = state_store.get_task_graph(task_id)
    if graph:
        try:
            # Send initial packet with the current graph state
            await websocket.send_json({
                "task_id": task_id,
                "status": graph["status"],
                "message": f"Connected to log stream for {task_id}. Re-syncing history.",
                "timestamp": graph["created_at"],
                "payload": {"graph": graph}
            })
        except Exception as e:
            logger.error(f"Failed to send history resync: {e}")
            
    try:
        # Keep connection open. Updates are pushed asynchronously by standard
        # ConnectionManager background task running aioredis subscription.
        while True:
            # Block and wait for client frames (ping/pong or text)
            await websocket.receive_text()
    except WebSocketDisconnect:
        await manager.disconnect(websocket, task_id)
    except Exception as e:
        logger.error(f"WebSocket error for task {task_id}: {e}")
        await manager.disconnect(websocket, task_id)

# ==============================================================================
# DASHBOARD PAGE ROUTE
# ==============================================================================

@router.get("/", response_class=HTMLResponse)
async def get_dashboard():
    """
    Serves the central glassmorphic control dashboard.
    """
    template_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "templates", "index.html")
    if os.path.exists(template_path):
        return FileResponse(template_path)
    else:
        return HTMLResponse(
            content="<h3>Dashboard Template not found! Please compile e:\\agentic_ai_orchestration\\templates\\index.html</h3>",
            status_code=500
        )
