from typing import Any, Dict
from utils.logger import setup_logger
from utils.gemini_service import gemini_service

logger = setup_logger("writer_agent")

class WriterAgent:
    """
    Writer Agent: Compiles the original query, planning steps, harvested reference sources,
    and structured analytical insights into a cohesive, production-grade, and beautifully formatted markdown report.
    """
    def __init__(self):
        self.gemini = gemini_service
        logger.info("Writer Agent initialized.")

    async def execute(
        self,
        original_query: str,
        plan_steps: str,
        retrieval_context: str,
        analysis_insights: str,
        task_id: str,
        step_id: str
    ) -> str:
        """
        Synthesizes all pipeline outputs into a comprehensive final markdown document.
        
        :param original_query: User's original request query.
        :param plan_steps: String representation of the planner's execution steps.
        :param retrieval_context: String representation of retrieved sources.
        :param analysis_insights: String representation of analytical insights.
        :param task_id: Unique task identifier.
        :param step_id: The specific subtask step identifier.
        :return: A high-fidelity markdown report string.
        """
        logger.info(f"Task {task_id} - Step {step_id}: Synthesizing final markdown report.")
        
        system_instruction = (
            "You are a Principal Technical Writer and Editorial Director. Your goal is to take various "
            "upstream agent outputs (Retrieval logs, analytical reports, task steps) and compile them "
            "into an authoritative, publication-quality, and deeply structured final markdown report.\n\n"
            "Style Guidelines:\n"
            "- Use rich markdown typography, headers, and bullet points.\n"
            "- Emphasize critical lessons, architectural decisions, and key statistics.\n"
            "- Ensure the writing is clear, comprehensive, highly professional, and ready for an executive presentation.\n"
            "- Do NOT leave placeholders. The document must be fully populated and self-contained.\n"
            "- Add a professional concluding section with actionable recommendations."
        )
        
        prompt = (
            f"Please synthesize the following multi-step agentic outputs into a final professional markdown document.\n\n"
            f"--- SYSTEM METADATA ---\n"
            f"Task ID: {task_id}\n"
            f"Step ID: {step_id}\n\n"
            f"--- ORIGINAL USER QUERY ---\n"
            f"{original_query}\n\n"
            f"--- DECOMPOSED PLAN STEPS ---\n"
            f"{plan_steps}\n\n"
            f"--- RETRIEVED HARVESTED CONTEXT ---\n"
            f"{retrieval_context}\n\n"
            f"--- ANALYTICAL INSIGHTS ---\n"
            f"{analysis_insights}\n\n"
            f"Synthesize the elements above. Output ONLY the polished, final markdown report."
        )
        
        task_context = {
            "task_id": task_id,
            "step_id": step_id,
            "agent_type": "writer",
            "payload": {
                "original_query_len": len(original_query)
            }
        }
        
        try:
            report_text = await self.gemini.generate_text(
                prompt=prompt,
                system_instruction=system_instruction,
                task_context=task_context
            )
            
            logger.info(f"Task {task_id} - Step {step_id}: Final markdown report successfully compiled.")
            return report_text
            
        except Exception as e:
            logger.error(f"Writer Agent failed for task {task_id}, step {step_id}: {e}")
            raise e
