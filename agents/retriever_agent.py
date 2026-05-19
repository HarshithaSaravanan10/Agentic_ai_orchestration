from typing import Any, Dict
from utils.logger import setup_logger
from utils.gemini_service import gemini_service

logger = setup_logger("retriever_agent")

class RetrieverAgent:
    """
    Retriever Agent: Simulates robust API/web scraping and document harvesting,
    producing rich structured text context based on search criteria.
    """
    def __init__(self):
        self.gemini = gemini_service
        logger.info("Retriever Agent initialized.")

    async def execute(self, search_query: str, task_id: str, step_id: str) -> Dict[str, Any]:
        """
        Gathers contextual resources matching the search query.
        
        :param search_query: Specific search topic to gather information on.
        :param task_id: Unique task identifier.
        :param step_id: The specific subtask step identifier.
        :return: A dictionary containing structured search results.
        """
        logger.info(f"Task {task_id} - Step {step_id}: Executing retrieval for: '{search_query}'")
        
        system_instruction = (
            "You are an expert search engine and data harvesting retriever. Your goal is to gather the most "
            "relevant, highly realistic, and factually rich resources matching a search query. "
            "Because this system operates in a sandboxed/isolated background environment, you must simulate the "
            "scraping and extraction of top-tier databases, professional articles, technical wikis, and news sources.\n\n"
            "CRITICAL: Return a structured JSON response only. The JSON must match this schema:\n"
            "{\n"
            "  \"query\": \"the evaluated search query\",\n"
            "  \"results\": [\n"
            "    {\n"
            "      \"source\": \"Name of publication, journal, or website\",\n"
            "      \"url\": \"https://example.com/simulated-url-path\",\n"
            "      \"title\": \"Title of the retrieved article or page\",\n"
            "      \"snippet\": \"A detailed paragraph full of facts, numbers, dates, and highly relevant content matching the query.\",\n"
            "      \"relevance\": 0.95\n"
            "    }\n"
            "  ],\n"
            "  \"summary\": \"A short summary aggregating the retrieved search context and themes.\"\n"
            "}\n"
            "Provide at least 3 distinct high-relevance search result snippets."
        )
        
        prompt = f"Perform data retrieval and harvest research sources for the following query: '{search_query}'"
        
        task_context = {
            "task_id": task_id,
            "step_id": step_id,
            "agent_type": "retriever",
            "payload": {"search_query": search_query}
        }
        
        try:
            retrieval_json = await self.gemini.generate_json(
                prompt=prompt,
                system_instruction=system_instruction,
                task_context=task_context
            )
            
            logger.info(
                f"Task {task_id} - Step {step_id}: Retrieved {len(retrieval_json.get('results', []))} "
                f"resources successfully."
            )
            return retrieval_json
            
        except Exception as e:
            logger.error(f"Retriever Agent failed for task {task_id}, step {step_id}: {e}")
            raise e
