import asyncio
import time
from typing import Dict, List, Any, Callable, Optional
from models.schemas import TaskStatus
from utils.logger import setup_logger
from utils.config import settings

logger = setup_logger("manual_batcher")

class ManualBatcher:
    """
    A custom, high-performance, async-safe manual batcher.
    Collects multiple individual incoming tasks, aggregates them into a batch,
    and dispatches them together once the batch size is reached or the timeout expires.
    """
    def __init__(
        self,
        batch_size: int = settings.BATCH_SIZE,
        timeout_seconds: float = settings.BATCH_TIMEOUT_SECONDS,
        enabled: bool = settings.BATCH_ENABLED
    ):
        self.batch_size = batch_size
        self.timeout_seconds = timeout_seconds
        self.enabled = enabled
        self.queue: asyncio.Queue = asyncio.Queue()
        self.running = False
        self._worker_task: Optional[asyncio.Task] = None
        self._dispatch_callback: Optional[Callable[[List[Dict[str, Any]]], Any]] = None
        
        logger.info(
            f"Initialized Manual Batcher (batch_size={self.batch_size}, "
            f"timeout={self.timeout_seconds}s, enabled={self.enabled})"
        )

    async def add_task(self, task_id: str, query: str) -> None:
        """
        Adds a new task request to the batching queue.
        """
        if not self.enabled:
            # If batching is disabled, we should ideally not call this.
            # But if we do, queue it anyway and let the worker process it immediately.
            pass
            
        task_item = {
            "task_id": task_id,
            "query": query,
            "queued_at": time.time()
        }
        await self.queue.put(task_item)
        logger.info(f"Task {task_id} successfully added to the batching queue. Queue size: {self.queue.qsize()}")

    async def start(self, dispatch_callback: Callable[[List[Dict[str, Any]]], Any]) -> None:
        """
        Starts the background batching worker loop.
        """
        if self.running:
            return
            
        self.running = True
        self._dispatch_callback = dispatch_callback
        self._worker_task = asyncio.create_task(self._batch_worker())
        logger.info("Background manual batching worker loop started successfully.")

    async def stop(self) -> None:
        """
        Gracefully shuts down the batcher, flushing any remaining tasks.
        """
        self.running = False
        if self._worker_task:
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
        
        # Flush any remaining tasks in the queue
        remaining_tasks = []
        while not self.queue.empty():
            remaining_tasks.append(await self.queue.get())
            
        if remaining_tasks and self._dispatch_callback:
            logger.info(f"Flushing {len(remaining_tasks)} remaining tasks during shutdown.")
            if asyncio.iscoroutinefunction(self._dispatch_callback):
                await self._dispatch_callback(remaining_tasks)
            else:
                self._dispatch_callback(remaining_tasks)
                
        logger.info("Manual batcher stopped.")

    async def _batch_worker(self) -> None:
        """
        Internal worker loop that continuously gathers tasks and flushes them
        when limits (size or timeout) are met.
        """
        while self.running:
            batch = []
            first_task_time = None
            
            # Wait for at least one item to start the batching timer
            try:
                # We block here until a task is available
                first_item = await self.queue.get()
                batch.append(first_item)
                first_task_time = time.time()
                self.queue.task_done()
                
                logger.info(f"First task {first_item['task_id']} added to new batch. Starting timer.")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error reading from batch queue: {e}")
                await asyncio.sleep(0.5)
                continue

            # Gather additional tasks until batch size is reached or timeout expires
            while len(batch) < self.batch_size:
                elapsed = time.time() - first_task_time
                remaining_time = self.timeout_seconds - elapsed
                
                if remaining_time <= 0:
                    logger.info(f"Batch timeout of {self.timeout_seconds}s reached. Flushing batch.")
                    break
                    
                try:
                    # Attempt to fetch another task with timeout
                    item = await asyncio.wait_for(self.queue.get(), timeout=remaining_time)
                    batch.append(item)
                    self.queue.task_done()
                    logger.info(f"Task {item['task_id']} aggregated into batch. Current batch size: {len(batch)}")
                except asyncio.TimeoutError:
                    logger.info(f"Batch timeout of {self.timeout_seconds}s reached (no new tasks). Flushing batch.")
                    break
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    logger.error(f"Error fetching aggregated tasks: {e}")
                    break

            # Dispatch the batch if it's not empty
            if batch:
                logger.info(f"Dispatching batch of {len(batch)} tasks for execution.")
                try:
                    if self._dispatch_callback:
                        if asyncio.iscoroutinefunction(self._dispatch_callback):
                            await self._dispatch_callback(batch)
                        else:
                            self._dispatch_callback(batch)
                    else:
                        logger.error("No dispatch callback registered for manual batcher!")
                except Exception as e:
                    logger.error(f"Error dispatching batch of tasks: {e}")
