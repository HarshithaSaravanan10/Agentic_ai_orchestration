import asyncio
import json
import time
from typing import Dict, List, Optional
from fastapi import WebSocket
from utils.logger import setup_logger
from utils.config import settings

logger = setup_logger("websocket_manager")

class ConnectionManager:
    """
    Manages active WebSocket connections grouped by task_id and streams
    live progress updates from the SQLite state store in real-time.
    """
    def __init__(self):
        # Maps task_id -> list of active WebSocket connections
        self._active_connections: Dict[str, List[WebSocket]] = {}
        # Maps task_id -> asyncio.Task running the SQLite log listener
        self._listeners: Dict[str, asyncio.Task] = {}
        
        logger.info("ConnectionManager initialized.")

    async def connect(self, websocket: WebSocket, task_id: str):
        """
        Accepts a WebSocket connection and registers it to listen to a task.
        """
        await websocket.accept()
        
        if task_id not in self._active_connections:
            self._active_connections[task_id] = []
            
        self._active_connections[task_id].append(websocket)
        logger.info(f"WebSocket connected for task {task_id}. Total connections for task: {len(self._active_connections[task_id])}")
        
        # Start an SQLite progress log listener task for this task_id if it doesn't already exist
        if task_id not in self._listeners:
            self._listeners[task_id] = asyncio.create_task(self._listen_to_sqlite_logs(task_id))
            logger.info(f"Spawned SQLite log listener for task {task_id}")

    async def disconnect(self, websocket: WebSocket, task_id: str):
        """
        Deregisters a WebSocket connection and performs cleanup if no more listeners.
        """
        if task_id in self._active_connections:
            if websocket in self._active_connections[task_id]:
                self._active_connections[task_id].remove(websocket)
                logger.info(f"WebSocket disconnected for task {task_id}.")
                
            # If there are no more active connections for this task, clean up resources
            if not self._active_connections[task_id]:
                del self._active_connections[task_id]
                
                # Cancel the background log listener task
                if task_id in self._listeners:
                    self._listeners[task_id].cancel()
                    try:
                        await self._listeners[task_id]
                    except asyncio.CancelledError:
                        pass
                    del self._listeners[task_id]
                    logger.info(f"Cleaned up SQLite log listener for task {task_id} (no active WebSocket clients).")

    async def broadcast(self, task_id: str, message: str):
        """
        Broadcasts a serialized ProgressUpdate message to all WebSockets listening to task_id.
        """
        if task_id in self._active_connections:
            connections = self._active_connections[task_id]
            logger.debug(f"Broadcasting update for task {task_id} to {len(connections)} clients.")
            
            # Send concurrently to avoid blocking
            await asyncio.gather(
                *[conn.send_text(message) for conn in connections],
                return_exceptions=True
            )

    async def _listen_to_sqlite_logs(self, task_id: str):
        """
        Background asyncio task that polls the SQLite database for progress updates
        and broadcasts them to all active client WebSockets.
        """
        from queues.state_store import state_store
        
        # Initialize tracking timestamp (slightly backwards to pull any rapid initial planning logs)
        last_timestamp = time.time() - 5.0
        logger.info(f"Background SQLite log listener active for task: {task_id}")
        
        try:
            while True:
                # Query SQLite for newly generated progress logs
                logs = state_store.get_progress_updates(task_id, since_timestamp=last_timestamp)
                
                for log in logs:
                    # Sync timestamp to ensure no duplicate streaming
                    last_timestamp = max(last_timestamp, log["timestamp"])
                    
                    # Broadcast raw serialized log straight to active websockets
                    await self.broadcast(task_id, json.dumps(log))
                
                # Dynamic poll intervals
                await asyncio.sleep(0.25)
                
        except asyncio.CancelledError:
            logger.debug(f"SQLite log listener for task {task_id} cancelled.")
        except Exception as e:
            logger.error(f"Error in SQLite log listener for task {task_id}: {e}")

# Global Connection Manager Instance
manager = ConnectionManager()
