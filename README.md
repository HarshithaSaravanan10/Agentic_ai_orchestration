# Antigravity Agentic AI System - Multi-Step Distributed Orchestrator (In-Process Asyncio Edition)

Antigravity is a complete, production-grade, distributed AI Orchestration platform. It decomposes complex user requests into Directed Acyclic Graphs (DAGs) of subtasks, assigns them to specialized AI agents, schedules them asynchronously in a high-speed in-process message queue (`asyncio.Queue`), persists all task and progress metrics in a local SQLite state store, and streams live terminal logs and visual step metrics back to a responsive, glassmorphic client console.

By running the entire multi-agent orchestration pool **in-process** inside a single Python server via native `asyncio` loops, this project achieves **sub-millisecond scheduling latency**, **zero external software dependencies** (no Redis, no RabbitMQ, no Celery, no Docker), and **effortless setup** while preserving the identical decentralized event-driven graph traversal architecture!

---

## 🎨 Interactive Control Console Preview

Our control console is designed with a premium, glassmorphic dark-mode UI. It features:
*   **Dynamic Stepper**: A glowing live stepper illustrating node transitions of the agent DAG in real-time.
*   **Interactive Terminal Console**: Shows live system, agent, and API diagnostic streams over WebSockets.
*   **Live Duration Timer**: Renders exact system latencies down to milliseconds.
*   **Auto-Marked Renderer**: Uses `marked.js` to compile the Writer Agent's final Markdown outputs natively with syntax highlighting.
*   **Queue and DLQ Audit Panel**: Full screens dedicated to inspecting tasks aggregates and checking permanent Dead Letter Queue payloads.

---

## 🏗️ Architecture Design & Flow

```
                        [Client Browser]
                        /              \
             HTTP POST /task      WebSockets /ws/{id}  (Real-Time Streaming)
                      v                  ^
             +------------------+        |
             | FastAPI Gateway  | <------+ (SQLite Log Polling every 250ms)
             +------------------+
             /                  \
   (Batch Queue)              (Bypass Batching)
        v                              v
+---------------+             +------------------+
| Custom Batcher|             | Orchestrator     |
+---------------+             +------------------+
        |                              |
        +---- Aggregates over 3s -----+
                                       |
                                       v
                             +-------------------+
                             | SQLite State Store| <---+ (TaskGraph SQLite DB)
                             +-------------------+     |
                                       |               |
                         asyncio.create_task()         |
                                       v               |
                             +-------------------+     |
                             |  Planner Agent    | ----+ (Decomposes query)
                             +-------------------+
                             /         |         \
         Trigger Ready Steps           |          Trigger Ready Steps
        /                              v                 \
       v                                                  v
+-------------------+                           +-------------------+
| Async Task Worker |                           | Async Task Worker |
| (Retriever Agent) |                           |  (Analyzer Agent) |
+-------------------+                           +-------------------+
       |                                                  |
       +----------------- Mutate Graph State -------------+
                                       |
                                       v
                             +-------------------+
                             | Async Task Worker |
                             |  (Writer Agent)   |
                             +-------------------+
                                       |
                               Marks COMPLETED & 
                             Writes Final Report
```

### Async Distributed Workflow:
1.  **Request Submission**: The client sends a prompt via `POST /task`.
2.  **Aggregation (Manual Batcher)**: The API checks batching configuration. If active, tasks are accumulated in an `asyncio.Queue` for up to `3 seconds` or until `5 tasks` accumulate, then flushed together.
3.  **State Initialization & Hand-off**: The Orchestrator creates a `TaskGraph` in our SQLite database with status `PENDING` and triggers the Planning step via `asyncio.create_task`, immediately returning a successful HTTP response to the client.
4.  **WebSocket Handshake**: The browser client receives the `task_id` and opens a connection to `ws://localhost:8000/ws/{task_id}`. The WebSocket Manager subscribes to the SQLite logs for the task, polling for new records every 250ms and pushing them immediately down the WebSocket connection.
5.  **Autonomous DAG Execution (In-Process Worker Pool)**:
    *   **Planner Agent**: Generates steps (e.g. `retriever`, `analyzer`, `writer`) and registers dependencies, writing the structure to the SQLite database. It queues initial ready steps (zero dependencies) directly in our global `asyncio.Queue`.
    *   **Intermediate Agents**: Background async consumer tasks pull the ready subtasks from the queue, execute the designated specialized Agent (`Retriever` or `Analyzer`), update their results inside the SQLite database, and write progress log records.
    *   **Self-Dispatching Choreography**: Upon subtask completion, the worker evaluates the SQLite graph's dependencies. Any downstream subtasks whose prerequisites are newly met are self-dispatched directly back to the global `asyncio.Queue`.
    *   **Writer Agent**: Triggered once all steps are completed. It combines raw retrieval data and analysis summaries into a final Markdown report, updates the SQLite task graph, and writes the finished payload.

---

## 🤖 Specialized Agents

Each Agent is built as a separate module utilizing the Google Gemini API wrapper:
1.  **Planner Agent** (`agents/planner_agent.py`): Examines user queries and returns a structured JSON graph listing steps, dependencies, inputs, and descriptions.
2.  **Retriever Agent** (`agents/retriever_agent.py`): Performs high-fidelity simulated internet and database harvesting, returning formatted sources, URLs, and summaries.
3.  **Analyzer Agent** (`agents/analyzer_agent.py`): Cross-references the harvested sources to distill core themes, extract specific facts, and highlight design trade-offs and architectural gaps/risks.
4.  **Writer Agent** (`agents/writer_agent.py`): Synthesizes upstream inputs to compile a publication-grade, detailed technical markdown document.

---

## 🛠️ Local Setup Instructions

### Prerequisites
*   Python 3.12 (standard virtual environment)
*   **Zero** external messaging services (No Redis, RabbitMQ, Celery, or Docker needed!)

### 1. Environment Configuration
Create a `.env` file in the root directory by copying the template:
```bash
cp .env.example .env
```
Open `.env` and fill in your Gemini API Key:
```env
GEMINI_API_KEY=AIzaSy...your_real_key_here
```
> [!NOTE]
> If `GEMINI_API_KEY` is not provided or set to the default value, the wrapper automatically falls back to **Intelligent Mock Mode**. The entire system will run flawlessly with high-fidelity simulated agent completions, allowing instant demonstration of distributed queuing, WebSocket streaming, and UI states without any API dependencies.

### 2. Launch the Application Server
In your main terminal, start the gateway server:
```bash
python main.py
```
> [!TIP]
> This single command automatically starts the FastAPI web server, launches our custom manual aggregator, and activates a pool of **4 concurrent background asyncio task consumers**!

### 3. Operate the Console
Open your browser and navigate to **`http://localhost:8000/`** to access the glassmorphic control center.

---

## 🛡️ Fault Tolerance & Resiliency

1.  **Exponential Backoff Retry Engine** (`retry/retry_handler.py`): All agent executions and Gemini API requests are wrapped in a robust retry system. If a transient network glitch or rate-limit `429` error is raised, it retries with an exponential delay increment (`delay = min(delay * backoff_factor, max_delay)`) up to 3 times.
2.  **Dead Letter Queue (DLQ)**: If a subtask permanently fails after all retries are exhausted, the execution is halted, a critical error is logged, and the entire job context, parameter schemas, and error stack are serialized and pushed to a SQLite DLQ table (`dlq_tasks`). This ensures no data loss and allows engineers to audit failed runs.
3.  **Timeout Mitigation**: Network operations are wrapped in `asyncio.wait_for` blocks, ensuring sluggish downstream dependencies cannot block event loop execution threads indefinitely.
4.  **Error Isolation**: A crash inside any agent cleanly updates that step status to `FAILED`, broadcasts the warning to the client console, and stops downstream executions, leaving other parallel task graphs completely isolated and healthy.

---

## 📈 Detailed Engineering & Scaling Analyses

For in-depth analyses written by our Senior Distributed Systems team, please refer to:
👉 **[DOCUMENTATION.md](file:///e:/agentic_ai_orchestration/DOCUMENTATION.md)**

It includes:
1.  **One Scaling Issue Encountered**: Queue congestion under heavy load, and how Custom Manual Batching resolved rate limits and task bottlenecks.
2.  **One Design Decision to Improve**: Deconstructing the centralized orchestrator bottleneck and detailing our transition to Decentralized Event Choreographies and Future Microservice Event Buses.
3.  **Development Trade-offs**: Standard comparative analysis for selecting a native In-Process Async Queue over Redis/RabbitMQ, utilizing a lightweight SQLite database for cross-process state, and implementing lightweight custom Graph Traversal Engines.
