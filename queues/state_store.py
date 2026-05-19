import os
import json
import time
import sqlite3
from typing import Dict, Any, List, Optional
from utils.config import settings
from utils.logger import setup_logger
from models.schemas import TaskGraph, TaskStatus, ProgressUpdate, AgentType

logger = setup_logger("state_store")

DB_FILE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "agent_tasks.db")

class StateStoreManager:
    """
    SQLite State Store and Log Persistence Manager.
    Replaces Redis Hash and List storage with standard, robust SQL tables.
    Completely thread-safe and process-safe by using transient connections.
    """
    def __init__(self):
        self.db_path = DB_FILE
        self._initialize_db()
        logger.info(f"State Store Manager initialized using SQLite at: {self.db_path}")

    def _get_connection(self) -> sqlite3.Connection:
        """
        Creates and returns a new SQLite connection.
        Ensures journal mode is WAL (Write-Ahead Logging) for safe concurrent reads/writes.
        """
        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        # Enable WAL mode for high concurrency
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _initialize_db(self) -> None:
        """
        Initializes the SQLite tables if they do not exist.
        """
        with self._get_connection() as conn:
            # 1. Tasks Table (TaskGraph structure)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    original_query TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    completed_at REAL,
                    final_response TEXT,
                    steps_json TEXT NOT NULL
                )
            """)
            
            # 2. Progress Logs Table (Pub/Sub streaming records)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS progress_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    step_id TEXT,
                    agent_type TEXT,
                    status TEXT NOT NULL,
                    message TEXT NOT NULL,
                    timestamp REAL NOT NULL,
                    payload_json TEXT
                )
            """)
            
            # 3. Dead Letter Queue (DLQ) Table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS dlq_tasks (
                    task_id TEXT PRIMARY KEY,
                    step_id TEXT,
                    agent_type TEXT,
                    error_message TEXT NOT NULL,
                    failed_at REAL NOT NULL,
                    payload_json TEXT NOT NULL
                )
            """)
            
            # Indexes for faster WebSocket streaming lookups
            conn.execute("CREATE INDEX IF NOT EXISTS idx_logs_task_timestamp ON progress_logs(task_id, timestamp);")
            conn.commit()
        logger.info("SQLite database tables initialized successfully.")

    # ==========================================================================
    # TASK STATE OPERATIONS (Replaces redis hashes)
    # ==========================================================================

    def set_task_graph(self, task_id: str, graph: Dict[str, Any]) -> None:
        """
        Saves or updates a TaskGraph in SQLite.
        """
        try:
            steps_str = json.dumps(graph.get("steps", []))
            with self._get_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO tasks (task_id, original_query, status, created_at, completed_at, final_response, steps_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(task_id) DO UPDATE SET
                        status = excluded.status,
                        completed_at = excluded.completed_at,
                        final_response = excluded.final_response,
                        steps_json = excluded.steps_json
                    """,
                    (
                        task_id,
                        graph.get("original_query", ""),
                        graph.get("status", TaskStatus.PENDING),
                        graph.get("created_at", time.time()),
                        graph.get("completed_at"),
                        graph.get("final_response"),
                        steps_str
                    )
                )
                conn.commit()
            logger.debug(f"Saved task graph for {task_id} in SQLite")
        except Exception as e:
            logger.error(f"Failed to set task graph for {task_id}: {e}")

    def get_task_graph(self, task_id: str) -> Optional[Dict[str, Any]]:
        """
        Retrieves a TaskGraph from SQLite.
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT task_id, original_query, status, created_at, completed_at, final_response, steps_json FROM tasks WHERE task_id = ?",
                    (task_id,)
                )
                row = cursor.fetchone()
                if row:
                    return {
                        "task_id": row["task_id"],
                        "original_query": row["original_query"],
                        "status": row["status"],
                        "created_at": row["created_at"],
                        "completed_at": row["completed_at"],
                        "final_response": row["final_response"],
                        "steps": json.loads(row["steps_json"])
                    }
        except Exception as e:
            logger.error(f"Failed to get task graph for {task_id}: {e}")
        return None

    def get_all_tasks(self) -> List[Dict[str, Any]]:
        """
        Retrieves all tasks stored in the system.
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT task_id, original_query, status, created_at, completed_at, final_response, steps_json FROM tasks")
                rows = cursor.fetchall()
                tasks = []
                for row in rows:
                    tasks.append({
                        "task_id": row["task_id"],
                        "original_query": row["original_query"],
                        "status": row["status"],
                        "created_at": row["created_at"],
                        "completed_at": row["completed_at"],
                        "final_response": row["final_response"],
                        "steps": json.loads(row["steps_json"])
                    })
                return tasks
        except Exception as e:
            logger.error(f"Failed to list all tasks: {e}")
            return []

    def update_step_status(
        self,
        task_id: str,
        step_id: str,
        status: TaskStatus,
        output_data: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Updates the status and output of a specific subtask step in the graph.
        """
        graph = self.get_task_graph(task_id)
        if not graph:
            logger.error(f"Cannot update step: Task graph {task_id} not found.")
            return None
            
        for step in graph.get("steps", []):
            if step["step_id"] == step_id:
                step["status"] = status
                if output_data is not None:
                    step["output_data"] = output_data
                if error is not None:
                    step["error"] = error
                break
                
        # Save updated graph
        self.set_task_graph(task_id, graph)
        return graph

    # ==========================================================================
    # STREAMING PROGRESS LOG OPERATIONS (Replaces redis pub/sub queues)
    # ==========================================================================

    def publish_progress(self, update: ProgressUpdate) -> None:
        """
        Persists a ProgressUpdate to SQLite for WebSocket delivery.
        """
        try:
            payload_str = json.dumps(update.payload) if update.payload is not None else None
            with self._get_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO progress_logs (task_id, step_id, agent_type, status, message, timestamp, payload_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        update.task_id,
                        update.step_id,
                        update.agent_type.value if update.agent_type else None,
                        update.status.value,
                        update.message,
                        update.timestamp,
                        payload_str
                    )
                )
                conn.commit()
            logger.debug(f"Logged progress step for task {update.task_id}: {update.message}")
        except Exception as e:
            logger.error(f"Failed to publish progress log for task {update.task_id}: {e}")

    def get_progress_updates(self, task_id: str, since_timestamp: float = 0.0) -> List[Dict[str, Any]]:
        """
        Retrieves logs for a task that occurred after a specific timestamp.
        Used by the WebSocket manager to query new logs.
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    """
                    SELECT step_id, agent_type, status, message, timestamp, payload_json 
                    FROM progress_logs 
                    WHERE task_id = ? AND timestamp > ?
                    ORDER BY id ASC
                    """,
                    (task_id, since_timestamp)
                )
                rows = cursor.fetchall()
                updates = []
                for row in rows:
                    updates.append({
                        "task_id": task_id,
                        "step_id": row["step_id"],
                        "agent_type": row["agent_type"],
                        "status": row["status"],
                        "message": row["message"],
                        "timestamp": row["timestamp"],
                        "payload": json.loads(row["payload_json"]) if row["payload_json"] else None
                    })
                return updates
        except Exception as e:
            logger.error(f"Failed to get progress logs for {task_id}: {e}")
            return []

    # ==========================================================================
    # DEAD LETTER QUEUE OPERATIONS (Replaces redis DLQ lists)
    # ==========================================================================

    def push_to_dlq(self, task_id: str, step_id: Optional[str], agent_type: Optional[str], error_message: str, payload: dict) -> None:
        """
        Persists a permanently failed task to the SQLite Dead Letter Queue table.
        """
        try:
            payload_str = json.dumps(payload)
            with self._get_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO dlq_tasks (task_id, step_id, agent_type, error_message, failed_at, payload_json)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(task_id) DO UPDATE SET
                        step_id = excluded.step_id,
                        agent_type = excluded.agent_type,
                        error_message = excluded.error_message,
                        failed_at = excluded.failed_at,
                        payload_json = excluded.payload_json
                    """,
                    (task_id, step_id, agent_type, error_message, time.time(), payload_str)
                )
                conn.commit()
            logger.warning(f"[DLQ] Successfully pushed failed task/step {task_id}/{step_id} to SQLite Dead Letter Queue")
        except Exception as e:
            logger.error(f"Failed to push task to DLQ: {e}")

    def get_dlq_tasks(self) -> List[Dict[str, Any]]:
        """
        Retrieves all permanently failed tasks from the DLQ.
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT task_id, step_id, agent_type, error_message, failed_at, payload_json FROM dlq_tasks ORDER BY failed_at DESC")
                rows = cursor.fetchall()
                dlq = []
                for row in rows:
                    dlq.append({
                        "task_id": row["task_id"],
                        "step_id": row["step_id"],
                        "agent_type": row["agent_type"],
                        "error_message": row["error_message"],
                        "failed_at": row["failed_at"],
                        "payload": json.loads(row["payload_json"])
                    })
                return dlq
        except Exception as e:
            logger.error(f"Failed to list DLQ: {e}")
            return []

# Instantiate Global SQLite State Store Manager
state_store = StateStoreManager()
