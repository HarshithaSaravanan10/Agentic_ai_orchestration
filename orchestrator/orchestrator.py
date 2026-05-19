import time
import uuid
from typing import Dict, Any
from utils.logger import setup_logger
from models.schemas import TaskStatus
import asyncio
from queues.state_store import state_store
from queues.worker import execute_planner_task

logger = setup_logger("orchestrator")

class Orchestrator:
    """
    Stateless orchestrator that initiates the event-driven multi-agent execution pipeline.
    It generates a unique task ID, saves an initial pending graph, and triggers
    the Planner Agent task in an in-process background event loop.
    """
    def __init__(self):
        logger.info("Stateless Orchestrator initialized.")

    async def start_task(self, query: str) -> str:
        """
        Kicks off a new multi-agent pipeline task asynchronously.
        
        :param query: The complex user request topic.
        :return: Unique task_id.
        """
        task_id = f"task_{uuid.uuid4().hex[:12]}"
        logger.info(f"Orchestrator creating task {task_id} for query: '{query[:60]}...'")
        
        # 1. Prepare initial graph state
        initial_graph = {
            "task_id": task_id,
            "original_query": query,
            "steps": [],
            "status": TaskStatus.PENDING,
            "created_at": time.time(),
            "completed_at": None,
            "final_response": None
        }
        
        # 2. Save initial state in SQLite state store
        state_store.set_task_graph(task_id, initial_graph)
        
        # 3. Offload planning execution to background asyncio task
        asyncio.create_task(execute_planner_task(task_id=task_id, query=query))
        
        logger.info(f"Task {task_id} launched in-process. Handing off orchestration to background workers.")
        return task_id

# Global Orchestrator Instance
orchestrator = Orchestrator()
