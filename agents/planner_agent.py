from typing import Any, Dict, List
from models.schemas import AgentType, TaskStatus
from utils.logger import setup_logger
from utils.gemini_service import gemini_service

logger = setup_logger("planner_agent")

class PlannerAgent:
    """
    Planner Agent: Decomposes complex user queries into a sequence of structured subtasks
    with clear execution dependencies, assigning each subtask to a specialized agent.
    """
    def __init__(self):
        self.gemini = gemini_service
        logger.info("Planner Agent initialized.")

    async def execute(self, query: str, task_id: str) -> Dict[str, Any]:
        """
        Decomposes the query into a structured execution plan.
        
        :param query: The original complex user query.
        :param task_id: Unique task identifier.
        :return: A dictionary representing the task plan conforming to TaskGraph schema structures.
        """
        logger.info(f"Decomposing task {task_id} with query: '{query}'")
        
        system_instruction = (
            "You are a master AI planning system. Your goal is to analyze a complex user query and "
            "decompose it into a highly logical, step-by-step execution plan consisting of subtasks. "
            "Each subtask must be assigned to one of the following specialized agents:\n"
            "1. 'retriever' - responsible for fetching external information, concepts, data, or context.\n"
            "2. 'analyzer' - responsible for digesting retrieved raw information, finding themes, extracting facts, and summarizing.\n"
            "3. 'writer' - responsible for compiling all elements into a rich, structured, highly professional markdown document.\n\n"
            "CRITICAL: You must return a structured JSON response only. Do not wrap in backticks or markdown, "
            "except when utilizing the JSON response mime type. The JSON must match this structure:\n"
            "{\n"
            "  \"task_id\": \"<task_id>\",\n"
            "  \"original_query\": \"<original_query>\",\n"
            "  \"steps\": [\n"
            "    {\n"
            "      \"step_id\": \"step_01_retrieval\",\n"
            "      \"agent_type\": \"retriever\",\n"
            "      \"description\": \"Describe the retrieval subtask specifically for the query\",\n"
            "      \"dependencies\": [],\n"
            "      \"input_data\": {\"query\": \"the specific search query derived from the user request\"}\n"
            "    },\n"
            "    {\n"
            "      \"step_id\": \"step_02_analysis\",\n"
            "      \"agent_type\": \"analyzer\",\n"
            "      \"description\": \"Describe the analysis subtask focusing on summarizing facts\",\n"
            "      \"dependencies\": [\"step_01_retrieval\"],\n"
            "      \"input_data\": {\"source_step\": \"step_01_retrieval\"}\n"
            "    },\n"
            "    {\n"
            "      \"step_id\": \"step_03_writing\",\n"
            "      \"agent_type\": \"writer\",\n"
            "      \"description\": \"Describe the synthesis and report-writing subtask\",\n"
            "      \"dependencies\": [\"step_02_analysis\"],\n"
            "      \"input_data\": {\"source_analysis\": \"step_02_analysis\"}\n"
            "    }\n"
            "  ]\n"
            "}\n"
            "Ensure step_id dependencies form a valid DAG (Directed Acyclic Graph) - meaning no cyclic dependencies, "
            "and steps execute in logical order."
        )
        
        prompt = (
            f"Decompose the following complex user query. Set task_id to '{task_id}'.\n"
            f"User Query: {query}"
        )
        
        task_context = {
            "task_id": task_id,
            "step_id": "planner_decomposition",
            "agent_type": "planner",
            "payload": {"query": query}
        }
        
        try:
            plan_json = await self.gemini.generate_json(
                prompt=prompt,
                system_instruction=system_instruction,
                task_context=task_context
            )
            
            # Lock the task parameters
            plan_json["task_id"] = task_id
            plan_json["original_query"] = query
            
            # 1. Fill in created_at so Pydantic validation succeeds
            import time
            from models.schemas import TaskGraph
            plan_json["created_at"] = time.time()
            
            # 2. Parse using Pydantic TaskGraph to automatically populate all defaults (like step status="pending")
            validated_graph = TaskGraph(**plan_json)
            
            # 3. Convert back to dictionary
            plan_dict = validated_graph.model_dump()
            
            logger.info(f"Successfully generated structured task decomposition with {len(plan_dict.get('steps', []))} steps.")
            return plan_dict
            
        except Exception as e:
            logger.error(f"Planner Agent failed to decompose task {task_id}: {e}")
            raise e
