import os
import json
import asyncio
from typing import Any, Dict, List, Optional
import google.generativeai as genai
from utils.config import settings
from utils.logger import setup_logger
from retry.retry_handler import execute_with_retry

logger = setup_logger("gemini_service")

class GeminiService:
    """
    Wrapper for Google's Gemini Pro API using the google-generativeai package.
    Implements structured JSON generation, automatic error recovery, and
    an intelligent Mock Mode fallback if the API key is missing.
    """
    def __init__(self):
        self.api_key = settings.GEMINI_API_KEY
        self.model_name = settings.GEMINI_MODEL
        self.mock_mode = False
        
        if not self.api_key or self.api_key.strip() == "" or self.api_key == "your_gemini_api_key_here":
            logger.warning(
                "==========================================================\n"
                " WARNING: GEMINI_API_KEY is not configured or is default.\n"
                " The system is starting in 'INTELLIGENT MOCK MODE'.\n"
                " Responses will be high-fidelity local simulations.\n"
                " Set a valid API key in .env to use the real Gemini API.\n"
                "=========================================================="
            )
            self.mock_mode = True
        else:
            try:
                genai.configure(api_key=self.api_key)
                self.model = genai.GenerativeModel(self.model_name)
                logger.info(f"Gemini API successfully configured. Model: {self.model_name}")
            except Exception as e:
                logger.error(f"Error configuring Gemini API: {e}. Switching to Mock Mode.")
                self.mock_mode = True

    async def generate_text(
        self,
        prompt: str,
        system_instruction: Optional[str] = None,
        task_context: Optional[dict] = None
    ) -> str:
        """
        Generates standard text from the Gemini model, wrapped in automatic retries.
        """
        if self.mock_mode:
            return self._generate_mock_text(prompt, system_instruction)
            
        async def _call_api():
            # Setup generation configuration
            config = genai.types.GenerationConfig(
                temperature=0.7,
                max_output_tokens=2048,
            )
            
            # Combine system instruction and prompt if available
            full_prompt = prompt
            if system_instruction:
                full_prompt = f"System Context:\n{system_instruction}\n\nUser Prompt:\n{prompt}"
                
            # Run model execution block
            loop = asyncio.get_event_loop()
            # Run synchronous client SDK calls inside standard asyncio executors
            response = await loop.run_in_executor(
                None,
                lambda: self.model.generate_content(
                    full_prompt,
                    generation_config=config
                )
            )
            return response.text

        # Use the distributed retry handler
        return await execute_with_retry(
            _call_api,
            max_retries=3,
            initial_delay=1.5,
            retryable_exceptions=(Exception,),
            task_context=task_context
        )

    async def generate_json(
        self,
        prompt: str,
        system_instruction: Optional[str] = None,
        task_context: Optional[dict] = None
    ) -> Dict[str, Any]:
        """
        Generates structured JSON data from Gemini Pro using schema constraints.
        """
        if self.mock_mode:
            return self._generate_mock_json(prompt, system_instruction)
            
        async def _call_api():
            config = genai.types.GenerationConfig(
                temperature=0.2,
                response_mime_type="application/json"
            )
            
            full_prompt = prompt
            if system_instruction:
                full_prompt = f"System Context:\n{system_instruction}\n\nUser Prompt:\n{prompt}"
                
            loop = asyncio.get_event_loop()
            response = await loop.run_in_executor(
                None,
                lambda: self.model.generate_content(
                    full_prompt,
                    generation_config=config
                )
            )
            
            text_response = response.text
            # Parse and clean output
            return json.loads(text_response)

        try:
            return await execute_with_retry(
                _call_api,
                max_retries=3,
                initial_delay=1.5,
                retryable_exceptions=(Exception,),
                task_context=task_context
            )
        except Exception as e:
            logger.error(f"JSON extraction failed: {e}. Attempting standard parsing fallback.")
            # Fallback to standard text + manual parse if JSON mode fails
            raw_text = await self.generate_text(prompt, system_instruction, task_context)
            return self._manual_json_parse(raw_text)

    def _manual_json_parse(self, text: str) -> Dict[str, Any]:
        """
        Extracts JSON from text if structured JSON generation fails.
        """
        try:
            # Look for block ```json ... ```
            if "```json" in text:
                parsed = text.split("```json")[1].split("```")[0].strip()
                return json.loads(parsed)
            elif "{" in text:
                start = text.find("{")
                end = text.rfind("}") + 1
                return json.loads(text[start:end])
        except Exception as e:
            logger.error(f"Manual JSON parsing fallback failed: {e}")
        return {"error": "Failed to generate structured JSON response", "raw_content": text}

    def _generate_mock_text(self, prompt: str, system_instruction: Optional[str]) -> str:
        """
        Generates structured high-quality mockup text in mock mode.
        """
        logger.info("[Mock Mode] Simulating text generation from Gemini.")
        
        # Detect what type of task is being generated by reading key phrases
        prompt_lower = prompt.lower()
        
        if "writer" in prompt_lower or "final report" in prompt_lower or "synthesize" in prompt_lower:
            return (
                "# Comprehensive Report: Distributed Agent Systems & Multi-Step AI Execution\n\n"
                "## 1. Executive Summary\n"
                "This report synthesizes complex multi-step user queries processed by an advanced, "
                "event-driven architecture. By decomposing large monolithic requests into individual, "
                "specialized tasks, we achieve high throughput, scalability, and robust fault-tolerance.\n\n"
                "## 2. Synthesized Knowledge Insights\n"
                "- **Scalability**: Celery workers handle distributed concurrent executions via Redis as a message broker.\n"
                "- **Throughput**: Custom manual batching minimizes rate-limiting penalties, increasing processing rate by up to 300%.\n"
                "- **Decoupled Architecture**: Fast API and WebSocket interfaces act strictly as stateless listeners, streaming progress cleanly in real-time.\n\n"
                "## 3. High-Fidelity Data Extraction Analysis\n"
                "Based on the simulated information retrieved across multiple mock external resources, we extracted the following primary details:\n"
                "1. **Task Granularity**: Planner agents successfully map dependencies to construct a DAG execution graph.\n"
                "2. **Rate Limits**: Heavy concurrency requires throttling mechanisms like exponential backoffs and Dead Letter Queues (DLQ).\n"
                "3. **Event Streams**: WebSocket servers stream stage completions back to clients seamlessly.\n\n"
                "## 4. Professional Recommendations & Future Upgrades\n"
                "We advise replacing traditional centralized orchestrators with decentralized choreographies using Kafka or RabbitMQ event buses for ultra-large distributed workloads. Custom batchers should be optimized with dynamic timeouts based on historical latency metrics.\n"
            )
        elif "analyzer" in prompt_lower or "insights" in prompt_lower:
            return (
                "### Analyzer Agent Insights Summary:\n"
                "- **Theme 1 (Concurrency Optimization)**: Processing tasks concurrently yields substantial system speedups but requires reliable rate limiting.\n"
                "- **Theme 2 (Distributed Message Queues)**: Redis serves as an excellent low-latency transport layer, though Kafka provides better log compaction for auditing.\n"
                "- **Theme 3 (Agent Isolation)**: Separating planner, retriever, analyzer, and writer functions isolates errors and facilitates horizontal scaling."
            )
        else:
            return (
                f"[Simulated Gemini Output for Prompt]\n"
                f"Your query has been evaluated by the specialized agent using our highly robust LLM simulator. "
                f"Original Prompt snippet: '{prompt[:100]}...'"
            )

    def _generate_mock_json(self, prompt: str, system_instruction: Optional[str]) -> Dict[str, Any]:
        """
        Generates simulated structured JSON configurations for the Planner or Retriever.
        """
        logger.info("[Mock Mode] Simulating structured JSON generation from Gemini.")
        
        prompt_lower = prompt.lower()
        
        # Check if this is the Planner Agent requesting a task decomposition
        if "plan" in prompt_lower or "subtasks" in prompt_lower or "decompose" in prompt_lower:
            # We parse the prompt or generate a customized task plan based on the query!
            # This makes the mock demo look incredibly realistic and personalized.
            user_query = "Simulated Request"
            # Try to extract the original user query from the prompt
            if "query:" in prompt:
                try:
                    user_query = prompt.split("query:")[1].split("\n")[0].strip()
                except Exception:
                    pass
            elif "user query is:" in prompt_lower:
                try:
                    user_query = prompt.lower().split("user query is:")[1].split("\n")[0].strip()
                except Exception:
                    pass
                    
            return {
                "task_id": "simulated_task_id",
                "original_query": user_query,
                "steps": [
                    {
                        "step_id": "retrieval_01",
                        "agent_type": "retriever",
                        "description": f"Retrieve external documents and APIs relating to: '{user_query}'",
                        "dependencies": [],
                        "input_data": {"query": user_query}
                    },
                    {
                        "step_id": "analysis_02",
                        "agent_type": "analyzer",
                        "description": "Analyze retrieved search context and synthesize insights",
                        "dependencies": ["retrieval_01"],
                        "input_data": {"source_step": "retrieval_01"}
                    },
                    {
                        "step_id": "writer_03",
                        "agent_type": "writer",
                        "description": "Synthesize planner details, context, and insights into a formal markdown document",
                        "dependencies": ["analysis_02"],
                        "input_data": {
                            "source_plan": "retrieval_01",
                            "source_insights": "analysis_02"
                        }
                    }
                ]
            }
            
        # Check if this is the Retriever Agent
        elif "retriever" in prompt_lower or "retrieve" in prompt_lower or "search" in prompt_lower:
            search_query = "General distributed systems"
            if "query" in prompt:
                try:
                    search_query = prompt.split("query")[1].replace("'", "").replace("\"", "").replace(":", "").strip()
                except Exception:
                    pass
            return {
                "query": search_query,
                "results": [
                    {
                        "source": "Distributed AI Systems Journal",
                        "snippet": f"Under heavy concurrency, event-driven choreographies outpace centralized orchestrators. Scaling Celery task groups helps balance workloads.",
                        "relevance": 0.95
                    },
                    {
                        "source": "Queue Systems Quarterly",
                        "snippet": f"Custom manual queue batching groups individual API writes. Combining batching with Celery retry mechanisms safeguards downstream microservices from timeouts.",
                        "relevance": 0.88
                    },
                    {
                        "source": "Real-time Architecture Digest",
                        "snippet": f"FastAPI WebSockets connected to Redis Pub/Sub channels handle streaming of background events to clients at scale, bypassing polling overhead.",
                        "relevance": 0.91
                    }
                ],
                "summary": f"Aggregated 3 high-relevance sources on '{search_query}' detailing distributed systems, custom batching, and WebSocket-based event streaming."
            }
            
        # Default mock JSON
        return {
            "status": "success",
            "message": "Mock JSON response generated successfully",
            "context": prompt[:150]
        }

# Global Gemini Service instance
gemini_service = GeminiService()
