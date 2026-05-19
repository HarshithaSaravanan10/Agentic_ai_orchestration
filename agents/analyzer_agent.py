from typing import Any, Dict, List
from utils.logger import setup_logger
from utils.gemini_service import gemini_service

logger = setup_logger("analyzer_agent")

class AnalyzerAgent:
    """
    Analyzer Agent: Performs structured data analysis on harvested search results,
    extracting key insights, cross-referencing facts, and outlining architectural gaps/risks.
    """
    def __init__(self):
        self.gemini = gemini_service
        logger.info("Analyzer Agent initialized.")

    async def execute(self, retrieved_context: Dict[str, Any], task_id: str, step_id: str) -> Dict[str, Any]:
        """
        Processes and analyzes the retrieved content to synthesize core structural findings.
        
        :param retrieved_context: Raw search results output from the Retriever Agent.
        :param task_id: Unique task identifier.
        :param step_id: The specific subtask step identifier.
        :return: A dictionary containing synthesized insights and facts.
        """
        logger.info(f"Task {task_id} - Step {step_id}: Executing analytical synthesis of retrieved context.")
        
        system_instruction = (
            "You are a Senior Data Analyst and Systems Research Specialist. Your job is to take raw, "
            "retrieved search data and perform a deep analysis. Extract key facts, identify major architectural "
            "or topical themes, evaluate technical trade-offs, and outline potential gaps or risks.\n\n"
            "CRITICAL: Return a structured JSON response only. The JSON must match this schema:\n"
            "{\n"
            "  \"key_insights\": [\n"
            "    {\n"
            "      \"theme\": \"Name of the theme or concept identified\",\n"
            "      \"description\": \"A thorough explanation of the finding supported by retrieved context\",\n"
            "      \"impact_level\": \"High, Medium, or Low\"\n"
            "    }\n"
            "  ],\n"
            "  \"extracted_facts\": [\n"
            "    \"Fact 1: Explicit specific fact or metric found in the search context\",\n"
            "    \"Fact 2: Another specific technical fact\"\n"
            "  ],\n"
            "  \"gaps_and_risks\": [\n"
            "    \"Identified risk 1: description of risk\",\n"
            "    \"Identified risk 2: description of risk\"\n"
            "  ]\n"
            "}\n"
            "Ensure the analysis is highly professional, rigorous, and directly grounded in the provided context."
        )
        
        prompt = (
            f"Analyze the following retrieved search context and synthesize professional insights.\n\n"
            f"Retrieved Context:\n"
            f"{retrieved_context}"
        )
        
        task_context = {
            "task_id": task_id,
            "step_id": step_id,
            "agent_type": "analyzer",
            "payload": {"retrieved_context_keys": list(retrieved_context.keys())}
        }
        
        try:
            analysis_json = await self.gemini.generate_json(
                prompt=prompt,
                system_instruction=system_instruction,
                task_context=task_context
            )
            
            logger.info(
                f"Task {task_id} - Step {step_id}: Analysis complete. "
                f"Extracted {len(analysis_json.get('key_insights', []))} insights."
            )
            return analysis_json
            
        except Exception as e:
            logger.error(f"Analyzer Agent failed for task {task_id}, step {step_id}: {e}")
            raise e
