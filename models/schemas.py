from enum import Enum
from typing import List, Dict, Any, Optional
from pydantic import BaseModel, Field

class AgentType(str, Enum):
    PLANNER = "planner"
    RETRIEVER = "retriever"
    ANALYZER = "analyzer"
    WRITER = "writer"

class TaskStatus(str, Enum):
    PENDING = "pending"
    BATCHED = "batched"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"

class TaskRequest(BaseModel):
    """
    User payload for starting a new multi-step agentic task.
    """
    query: str = Field(..., description="The complex user request to process")
    bypass_batching: bool = Field(default=False, description="If true, bypasses manual batching for immediate execution")

class TaskResponse(BaseModel):
    """
    Synchronous response returned immediately to the client.
    """
    task_id: str = Field(..., description="Unique identifier for the created task")
    status: TaskStatus = Field(..., description="Initial status of the task")
    message: str = Field(..., description="Details about task creation or batch status")

class TaskStep(BaseModel):
    """
    Represents a specific step in the decomposed agentic plan.
    """
    step_id: str = Field(..., description="Unique ID for this subtask step")
    agent_type: AgentType = Field(..., description="The specialized agent assigned to this step")
    description: str = Field(..., description="Human-readable description of what this subtask does")
    status: TaskStatus = Field(default=TaskStatus.PENDING, description="Current execution state of the step")
    dependencies: List[str] = Field(default_factory=list, description="IDs of steps that must complete before this runs")
    input_data: Dict[str, Any] = Field(default_factory=dict, description="Input parameters passed to this agent")
    output_data: Optional[Dict[str, Any]] = Field(default=None, description="Output payload produced by the agent")
    error: Optional[str] = Field(default=None, description="Error message if the step fails")

class TaskGraph(BaseModel):
    """
    Represents the decomposed plan, structure, and execution state of a user's multi-step request.
    """
    task_id: str = Field(..., description="The top-level task identifier")
    original_query: str = Field(..., description="The original complex user query")
    steps: List[TaskStep] = Field(..., description="All subtasks scheduled for execution")
    status: TaskStatus = Field(default=TaskStatus.PENDING, description="Overall execution status")
    created_at: float = Field(..., description="Epoch timestamp of creation")
    completed_at: Optional[float] = Field(default=None, description="Epoch timestamp of completion")
    final_response: Optional[str] = Field(default=None, description="Polished final markdown response from the Writer agent")

class ProgressUpdate(BaseModel):
    """
    Progress update packet streamed live via WebSockets.
    """
    task_id: str = Field(..., description="Task identifier")
    step_id: Optional[str] = Field(default=None, description="Specific subtask step identifier (if applicable)")
    agent_type: Optional[AgentType] = Field(default=None, description="The agent generating the update")
    status: TaskStatus = Field(..., description="Status of the task/step")
    message: str = Field(..., description="Human-readable progress narrative")
    timestamp: float = Field(..., description="Epoch timestamp of the update event")
    payload: Optional[Dict[str, Any]] = Field(default=None, description="Optional intermediate data context")
