import asyncio
import json
import time
from typing import Callable, Any, Type, Tuple, Optional
from utils.logger import setup_logger
from utils.config import settings

logger = setup_logger("retry_handler")

def push_to_dlq(task_id: str, step_id: Optional[str], agent_type: Optional[str], error_message: str, payload: dict):
    """
    Pushes a permanently failed task to the SQLite State Store Dead Letter Queue (DLQ).
    """
    try:
        from queues.state_store import state_store
        state_store.push_to_dlq(
            task_id=task_id,
            step_id=step_id,
            agent_type=agent_type,
            error_message=error_message,
            payload=payload
        )
    except Exception as e:
        logger.error(f"Failed to push task to DLQ: {e}")

async def execute_with_retry(
    func: Callable[..., Any],
    *args,
    max_retries: int = 3,
    initial_delay: float = 1.0,
    backoff_factor: float = 2.0,
    max_delay: float = 8.0,
    retryable_exceptions: Tuple[Type[Exception], ...] = (Exception,),
    task_context: Optional[dict] = None,
    **kwargs
) -> Any:
    """
    Executes an async function with exponential backoff retry logic.
    If execution completely fails after max_retries, logs to the Dead Letter Queue.
    
    :param func: Async function to execute.
    :param max_retries: Total number of retries before failure.
    :param initial_delay: Initial wait duration in seconds.
    :param backoff_factor: Multiplier to increase delay each retry.
    :param max_delay: Upper cap on the retry delay in seconds.
    :param retryable_exceptions: Exceptions that trigger a retry.
    :param task_context: Metadata about the active job to write to the DLQ in case of permanent failure.
    """
    delay = initial_delay
    last_exception = None
    
    # Context format: {"task_id": "...", "step_id": "...", "agent_type": "...", "payload": {...}}
    ctx = task_context or {}
    task_id = ctx.get("task_id", "unknown_task")
    step_id = ctx.get("step_id", "unknown_step")
    agent_type = ctx.get("agent_type", "unknown_agent")
    payload = ctx.get("payload", {})

    for attempt in range(1, max_retries + 2):  # 1 initial attempt + max_retries
        try:
            logger.info(f"Executing {func.__name__} (Attempt {attempt}/{max_retries + 1}) for task {task_id}")
            return await func(*args, **kwargs)
        except retryable_exceptions as e:
            last_exception = e
            remaining_attempts = max_retries - attempt + 1
            
            if remaining_attempts <= 0:
                logger.error(
                    f"Permanent failure: {func.__name__} failed for task {task_id} after {max_retries + 1} attempts. "
                    f"Error: {str(e)}"
                )
                break
                
            logger.warning(
                f"Transient error in {func.__name__} for task {task_id} (Attempt {attempt}): {str(e)}. "
                f"Retrying in {delay:.2f}s... ({remaining_attempts} retries left)"
            )
            
            await asyncio.sleep(delay)
            delay = min(delay * backoff_factor, max_delay)
            
    # If we reached here, the execution permanently failed. Push to DLQ.
    error_msg = f"{type(last_exception).__name__}: {str(last_exception)}"
    push_to_dlq(
        task_id=task_id,
        step_id=step_id,
        agent_type=agent_type,
        error_message=error_msg,
        payload=payload
    )
    raise last_exception
