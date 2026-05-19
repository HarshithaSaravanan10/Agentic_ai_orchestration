import asyncio
import time
import json
from typing import Dict, Any, List, Optional
from utils.logger import setup_logger
from models.schemas import TaskStatus, AgentType, ProgressUpdate
from queues.state_store import state_store

logger = setup_logger("task_worker")

# Global asyncio Queue to coordinate subtask executions
task_queue: asyncio.Queue = asyncio.Queue()

# Store references to active background worker tasks
_worker_tasks: List[asyncio.Task] = []
_workers_running = False

async def start_workers(concurrency: int = 4) -> None:
    """
    Spawns background asyncio consumer worker loops.
    """
    global _workers_running
    if _workers_running:
        return
        
    _workers_running = True
    for i in range(1, concurrency + 1):
        task = asyncio.create_task(_worker_loop(i))
        _worker_tasks.append(task)
    logger.info(f"In-process Async Worker Pool started with {concurrency} concurrent consumers.")

async def stop_workers() -> None:
    """
    Gracefully stops background asyncio consumer workers.
    """
    global _workers_running
    if not _workers_running:
        return
        
    _workers_running = False
    logger.info("Shutting down background async worker pool...")
    for task in _worker_tasks:
        task.cancel()
        
    # Settle cancelled tasks
    await asyncio.gather(*_worker_tasks, return_exceptions=True)
    _worker_tasks.clear()
    logger.info("Background async worker pool stopped.")

async def _worker_loop(worker_id: int) -> None:
    """
    Continuous queue consumer loop that pulls subtasks from task_queue and executes them.
    """
    logger.debug(f"Async Worker {worker_id} listening for ready subtasks...")
    while _workers_running:
        try:
            # Block until an agent subtask is put in the queue
            task_item = await task_queue.get()
            
            task_id = task_item["task_id"]
            step_id = task_item["step_id"]
            agent_type = task_item["agent_type"]
            input_data = task_item["input_data"]
            
            logger.info(f"Worker {worker_id} processing step {step_id} for task {task_id}")
            
            # Execute step asynchronously
            await execute_agent_step_task(task_id, step_id, agent_type, input_data)
            
            task_queue.task_done()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Error in Worker {worker_id} loop: {e}")
            await asyncio.sleep(1.0)

# ==============================================================================
# IN-PROCESS TASK EXECUTIONS
# ==============================================================================

async def execute_planner_task(task_id: str, query: str) -> None:
    """
    Initiates planning step, decomposes the complex query into steps,
    saves the DAG to SQLite, and triggers first dependency-free tasks.
    """
    logger.info(f"Planner starting decomposition for task_id: {task_id}")
    
    update_progress(
        task_id=task_id,
        status=TaskStatus.RUNNING,
        message="[Planner] Decomposing complex request and mapping subtask dependencies...",
        agent_type=AgentType.PLANNER
    )
    
    from agents.planner_agent import PlannerAgent
    planner = PlannerAgent()
    
    try:
        # Native async await execution
        plan_graph = await planner.execute(query=query, task_id=task_id)
        
        plan_graph["status"] = TaskStatus.RUNNING
        plan_graph["created_at"] = time.time()
        
        # Save task state to SQLite
        state_store.set_task_graph(task_id, plan_graph)
        
        update_progress(
            task_id=task_id,
            status=TaskStatus.RUNNING,
            message="[✓] Planning completed. Subtask dependency graph successfully constructed.",
            agent_type=AgentType.PLANNER,
            payload={"steps": plan_graph["steps"]}
        )
        
        # Trigger initial ready steps
        await trigger_ready_steps(task_id, plan_graph)
        
    except Exception as e:
        error_msg = f"Planning decomposition failed: {str(e)}"
        logger.error(error_msg)
        
        update_progress(
            task_id=task_id,
            status=TaskStatus.FAILED,
            message=f"[✗] Planning failed: {error_msg}",
            agent_type=AgentType.PLANNER
        )
        
        failed_graph = {
            "task_id": task_id,
            "original_query": query,
            "steps": [],
            "status": TaskStatus.FAILED,
            "created_at": time.time(),
            "completed_at": time.time(),
            "final_response": None
        }
        state_store.set_task_graph(task_id, failed_graph)
        
        from retry.retry_handler import push_to_dlq
        push_to_dlq(
            task_id=task_id,
            step_id="planner_decomposition",
            agent_type="planner",
            error_message=error_msg,
            payload={"query": query}
        )

async def execute_agent_step_task(task_id: str, step_id: str, agent_type: str, input_data: dict) -> None:
    """
    Executes an intermediate agent subtask (Retriever or Analyzer),
    saves results to SQLite, and queues any downstream ready tasks.
    """
    logger.info(f"Subtask active: Task {task_id} - Step {step_id} ({agent_type})")
    
    state_store.update_step_status(task_id, step_id, TaskStatus.RUNNING)
    
    agent_type_enum = AgentType(agent_type)
    update_progress(
        task_id=task_id,
        step_id=step_id,
        status=TaskStatus.RUNNING,
        message=f"[{agent_type.capitalize()} Agent] Executing assigned subtask: {step_id}...",
        agent_type=agent_type_enum
    )
    
    try:
        output_data = {}
        
        if agent_type_enum == AgentType.RETRIEVER:
            from agents.retriever_agent import RetrieverAgent
            retriever = RetrieverAgent()
            search_query = input_data.get("query") or "General AI orchestration"
            
            output_data = await retriever.execute(search_query, task_id, step_id)
            
            update_progress(
                task_id=task_id,
                step_id=step_id,
                status=TaskStatus.COMPLETED,
                message=f"[✓] Retrieval completed. Aggregated details on '{search_query}'.",
                agent_type=agent_type_enum,
                payload={"results_count": len(output_data.get("results", []))}
            )
            
        elif agent_type_enum == AgentType.ANALYZER:
            from agents.analyzer_agent import AnalyzerAgent
            analyzer = AnalyzerAgent()
            
            source_step_id = input_data.get("source_step")
            retrieved_payload = {}
            
            if source_step_id:
                latest_graph = state_store.get_task_graph(task_id)
                for step in latest_graph.get("steps", []):
                    if step["step_id"] == source_step_id:
                        retrieved_payload = step.get("output_data") or {}
                        break
            
            output_data = await analyzer.execute(retrieved_payload, task_id, step_id)
            
            update_progress(
                task_id=task_id,
                step_id=step_id,
                status=TaskStatus.COMPLETED,
                message=f"[✓] Analysis completed. Extracted {len(output_data.get('key_insights', []))} key strategic insights.",
                agent_type=agent_type_enum,
                payload={"insights_count": len(output_data.get("key_insights", []))}
            )
            
        else:
            raise ValueError(f"Unsupported intermediate agent type: {agent_type}")
            
        # Update step status to COMPLETED and store outputs in SQLite
        updated_graph = state_store.update_step_status(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.COMPLETED,
            output_data=output_data
        )
        
        # Trigger downstream ready steps
        if updated_graph:
            await trigger_ready_steps(task_id, updated_graph)
            
    except Exception as e:
        error_msg = f"Step {step_id} failed: {str(e)}"
        logger.error(error_msg)
        
        updated_graph = state_store.update_step_status(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.FAILED,
            error=error_msg
        )
        
        update_progress(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.FAILED,
            message=f"[✗] Subtask failure in {step_id}: {error_msg}",
            agent_type=agent_type_enum
        )
        
        if updated_graph:
            updated_graph["status"] = TaskStatus.FAILED
            updated_graph["completed_at"] = time.time()
            state_store.set_task_graph(task_id, updated_graph)

async def execute_writer_task(task_id: str, step_id: str, input_data: dict) -> None:
    """
    Compiles report by assembling Retriever and Analyzer step outputs,
    running the Writer Agent, and completing the high-level task.
    """
    logger.info(f"Writer synthesis executing for: Task {task_id} - Step {step_id}")
    
    state_store.update_step_status(task_id, step_id, TaskStatus.RUNNING)
    
    update_progress(
        task_id=task_id,
        step_id=step_id,
        status=TaskStatus.RUNNING,
        message="[Writer Agent] Compiling reference sources and analytical insights into final report...",
        agent_type=AgentType.WRITER
    )
    
    from agents.writer_agent import WriterAgent
    writer = WriterAgent()
    
    try:
        latest_graph = state_store.get_task_graph(task_id)
        if not latest_graph:
            raise ValueError(f"Task graph {task_id} missing during final synthesis.")
            
        original_query = latest_graph.get("original_query", "")
        plan_steps = ""
        retrieval_context = ""
        analysis_insights = ""
        
        steps_list = []
        for step in latest_graph.get("steps", []):
            s_id = step["step_id"]
            a_type = step["agent_type"]
            status = step["status"]
            desc = step["description"]
            steps_list.append(f"- Step: {s_id} | Agent: {a_type} | Description: {desc} | Status: {status}")
            
            if step["agent_type"] == AgentType.RETRIEVER:
                retrieval_context += f"### Harvested Source Context for step {s_id}:\n{json.dumps(step.get('output_data', {}), indent=2)}\n\n"
            elif step["agent_type"] == AgentType.ANALYZER:
                analysis_insights += f"### Analytical Insights for step {s_id}:\n{json.dumps(step.get('output_data', {}), indent=2)}\n\n"
                
        plan_steps = "\n".join(steps_list)
        
        final_markdown = await writer.execute(
            original_query=original_query,
            plan_steps=plan_steps,
            retrieval_context=retrieval_context,
            analysis_insights=analysis_insights,
            task_id=task_id,
            step_id=step_id
        )
        
        state_store.update_step_status(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.COMPLETED,
            output_data={"report_length": len(final_markdown)}
        )
        
        latest_graph = state_store.get_task_graph(task_id)
        if latest_graph:
            latest_graph["status"] = TaskStatus.COMPLETED
            latest_graph["completed_at"] = time.time()
            latest_graph["final_response"] = final_markdown
            state_store.set_task_graph(task_id, latest_graph)
            
        update_progress(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.COMPLETED,
            message="[✓] Writing completed. Final synthesized report is fully compiled!",
            agent_type=AgentType.WRITER,
            payload={"final_report": final_markdown}
        )
        
    except Exception as e:
        error_msg = f"Writer step failed: {str(e)}"
        logger.error(error_msg)
        
        state_store.update_step_status(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.FAILED,
            error=error_msg
        )
        
        latest_graph = state_store.get_task_graph(task_id)
        if latest_graph:
            latest_graph["status"] = TaskStatus.FAILED
            latest_graph["completed_at"] = time.time()
            state_store.set_task_graph(task_id, latest_graph)
            
        update_progress(
            task_id=task_id,
            step_id=step_id,
            status=TaskStatus.FAILED,
            message=f"[✗] Synthesis compilation failure: {error_msg}",
            agent_type=AgentType.WRITER
        )

# ==============================================================================
# ORCHESTRATION EVENT ENGINE HELPERS
# ==============================================================================

async def trigger_ready_steps(task_id: str, graph: Dict[str, Any]) -> None:
    """
    Evaluates the SQLite task graph to find PENDING steps whose dependencies
    are COMPLETED, putting them in the async task_queue for workers to consume.
    """
    steps = graph.get("steps", [])
    status = graph.get("status", TaskStatus.PENDING)
    
    if status == TaskStatus.FAILED:
        return
        
    all_completed = True
    writer_step = None
    
    for step in steps:
        step_id = step["step_id"]
        agent_type = step["agent_type"]
        step_status = step["status"]
        dependencies = step["dependencies"]
        input_data = step["input_data"]
        
        if agent_type == AgentType.WRITER:
            writer_step = step
            if step_status != TaskStatus.COMPLETED:
                all_completed = False
            continue
            
        if step_status != TaskStatus.COMPLETED:
            all_completed = False
            
        if step_status == TaskStatus.PENDING:
            deps_satisfied = True
            for dep_id in dependencies:
                dep_status = next((s["status"] for s in steps if s["step_id"] == dep_id), None)
                if dep_status != TaskStatus.COMPLETED:
                    deps_satisfied = False
                    break
                    
            if deps_satisfied:
                state_store.update_step_status(task_id, step_id, TaskStatus.PENDING)
                
                logger.info(f"Event Engine: Queueing ready step {step_id} for task {task_id}")
                await task_queue.put({
                    "task_id": task_id,
                    "step_id": step_id,
                    "agent_type": agent_type,
                    "input_data": input_data
                })

    # If all intermediate steps are completed, queue the final Writer agent
    if all_completed == False and writer_step and writer_step["status"] == TaskStatus.PENDING:
        writer_deps_satisfied = True
        for dep_id in writer_step["dependencies"]:
            dep_status = next((s["status"] for s in steps if s["step_id"] == dep_id), None)
            if dep_status != TaskStatus.COMPLETED:
                writer_deps_satisfied = False
                break
                
        if writer_deps_satisfied:
            step_id = writer_step["step_id"]
            state_store.update_step_status(task_id, step_id, TaskStatus.PENDING)
            
            logger.info(f"Event Engine: Triggering final Writer synthesis {step_id} for task {task_id}")
            asyncio.create_task(execute_writer_task(task_id, step_id, writer_step["input_data"]))
            
    if all_completed:
        logger.info(f"Event Engine: Task {task_id} has resolved all subtasks cleanly.")

def update_progress(
    task_id: str,
    status: TaskStatus,
    message: str,
    step_id: Optional[str] = None,
    agent_type: Optional[AgentType] = None,
    payload: Optional[Dict[str, Any]] = None
) -> None:
    """
    Publishes a live progress update by appending it directly to the SQLite table.
    """
    update = ProgressUpdate(
        task_id=task_id,
        step_id=step_id,
        agent_type=agent_type,
        status=status,
        message=message,
        timestamp=time.time(),
        payload=payload
    )
    state_store.publish_progress(update)
