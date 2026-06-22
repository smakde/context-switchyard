import os
import logging
import asyncio
import json
import uuid
from typing import Dict, Any, Optional, List, Set
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Depends, HTTPException, Query, status
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis
from pydantic import BaseModel, Field

from src.rbac import (
    get_client_by_api_key,
    verify_tool_access,
    verify_sql_safety,
    ClientProfile
)
from src.rate_limiter import RedisTokenBucketRateLimiter
from src.sandbox import DockerSandboxManager
from src.db import execute_query, init_db, close_connection_pool

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("gateway")

redis_client: Optional[Redis] = None
rate_limiter: Optional[RedisTokenBucketRateLimiter] = None
sandbox_manager: Optional[DockerSandboxManager] = None

active_sessions: Dict[str, asyncio.Queue] = {}
session_clients: Dict[str, ClientProfile] = {}

# Keep strong references to running background tasks to prevent garbage collection mid-execution
background_tasks: Set[asyncio.Task] = set()

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manages application startup and shutdown hook lifecycles."""
    global redis_client, rate_limiter, sandbox_manager
    redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    logger.info(f"Connecting to Redis at {redis_url}")
    redis_client = Redis.from_url(redis_url, decode_responses=True)
    rate_limiter = RedisTokenBucketRateLimiter(redis_client)
    sandbox_manager = DockerSandboxManager()
    
    db_url = os.getenv("DATABASE_URL")
    if db_url:
        logger.info("Initializing PostgreSQL schema and pooling...")
        try:
            await asyncio.to_thread(init_db)
            logger.info("PostgreSQL initialization successful.")
        except Exception as e:
            logger.error(f"PostgreSQL initialization failed: {e}")
    else:
        logger.warning("DATABASE_URL is not set. Database operations will fail unless configured.")
        
    yield
    
    if redis_client:
        await redis_client.aclose()
    await asyncio.to_thread(close_connection_pool)

app = FastAPI(
    title="Context Switchyard Secure Gateway",
    description="Secure Model Context Protocol (MCP) gateway proxying client tool requests with built-in RBAC and rate-limiting.",
    lifespan=lifespan
)

class JsonRpcRequest(BaseModel):
    """Pydantic schema representing a JSON-RPC 2.0 request payload."""
    jsonrpc: str = Field("2.0", pattern="^2.0$")
    method: str
    params: Optional[Dict[str, Any]] = None
    id: Optional[Any] = None

MOCK_KNOWLEDGE_BASE = [
    {"id": 1, "title": "Remote Work Policy", "content": "Employees can work remotely up to 3 days per week with manager approval. Core hours are 10:00 to 16:00."},
    {"id": 2, "title": "API Key Rotation", "content": "All API keys must be rotated every 90 days. Never share API keys in public repositories or commits."},
    {"id": 3, "title": "Database Backups", "content": "Database backups run daily at 02:00 UTC. Backups are stored with AES-256 encryption in cold storage."},
    {"id": 4, "title": "Expense Policy", "content": "Reimbursement requests for expenses under $50 do not require receipts, but must have manager approval."},
    {"id": 5, "title": "Switchyard Architecture", "content": "Context Switchyard routes connections between agents and enterprise sources, enforcing RBAC and rate limits."}
]

TOOL_COSTS = {
    "search_vector": 1,
    "execute_sql": 5,
    "run_code": 10
}

RATE_LIMIT_CONFIGS = {
    "admin": (20, 2.0),
    "analyst": (10, 0.5),
    "read_only": (5, 0.1)
}

BUDGET_LIMITS = {
    "admin": 1000,
    "analyst": 200,
    "read_only": 50
}

async def authenticate_client(request: Request, api_key: Optional[str] = Query(None)) -> ClientProfile:
    """Dependency resolver validating request credentials and resolving ClientProfile details."""
    key = request.headers.get("X-API-Key") or api_key
    if not key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing API key. Provide via 'X-API-Key' header or 'api_key' query parameter."
        )
    
    client = get_client_by_api_key(key)
    if not client:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API key."
        )
    return client

@app.get("/health")
def health_check():
    """Validates service health and network reachability."""
    return {
        "status": "healthy",
        "service": "context-switchyard"
    }

@app.get("/mcp/sse")
async def mcp_sse(request: Request, client: ClientProfile = Depends(authenticate_client)):
    """Establishes an SSE stream connection context for the validated client session."""
    session_id = str(uuid.uuid4())
    queue = asyncio.Queue()
    active_sessions[session_id] = queue
    session_clients[session_id] = client

    logger.info(f"New SSE connection established: session={session_id}, client={client.client_id}, role={client.role}")

    async def event_generator():
        post_uri = f"/mcp/message?session_id={session_id}"
        yield f"event: endpoint\ndata: {post_uri}\n\n"

        try:
            while True:
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=10.0)
                    yield f"event: message\ndata: {json.dumps(msg)}\n\n"
                    queue.task_done()
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except Exception as e:
            logger.error(f"Error in SSE event generator: {e}")
            raise
        finally:
            logger.info(f"SSE connection closed/cleaned up for session={session_id}")
            active_sessions.pop(session_id, None)
            session_clients.pop(session_id, None)

    return StreamingResponse(event_generator(), media_type="text/event-stream")

@app.post("/mcp/message")
async def mcp_message(request: Request, session_id: str = Query(...)):
    """Receives JSON-RPC 2.0 client requests and executes them asynchronously."""
    if session_id not in active_sessions:
        raise HTTPException(status_code=404, detail="Session not found or expired.")

    client = session_clients[session_id]
    queue = active_sessions[session_id]

    try:
        body = await request.json()
        payload = JsonRpcRequest.model_validate(body)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON-RPC format: {e}")

    # Track tasks to prevent GC reclamation during execution
    task = asyncio.create_task(process_mcp_request(payload, client, queue))
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)
    
    return {"status": "Accepted"}

async def process_mcp_request(payload: JsonRpcRequest, client: ClientProfile, queue: asyncio.Queue):
    """Routes the parsed JSON-RPC payload to its respective tool handler function."""
    req_id = payload.id
    method = payload.method
    params = payload.params or {}

    logger.info(f"Handling JSON-RPC request session: client={client.client_id}, method={method}")

    if method == "tools/list":
        await handle_tools_list(req_id, client, queue)
    elif method == "tools/call":
        await handle_tools_call(req_id, params, client, queue)
    else:
        error_resp = make_jsonrpc_error(req_id, -32601, f"Method not found: {method}")
        await queue.put(error_resp)

async def handle_tools_list(req_id: Any, client: ClientProfile, queue: asyncio.Queue):
    """Lists tool metadata definitions exposed to the client depending on allowed permissions."""
    tools = []
    
    if verify_tool_access(client, "search_vector"):
        tools.append({
            "name": "search_vector",
            "description": "Searches the enterprise vector database for semantic policy matches. Returns matching text snippets.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Semantic query describing what policy or document to search for."
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Max number of matching results to return (default 3).",
                        "default": 3
                    }
                },
                "required": ["query"]
            }
        })

    if verify_tool_access(client, "execute_sql"):
        tools.append({
            "name": "execute_sql",
            "description": "Runs a SQL query against the enterprise PostgreSQL database. Analysts are blocked from reading sensitive columns (salary, ssn) and cannot execute destructive writing actions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sql_query": {
                        "type": "string",
                        "description": "A PostgreSQL compliant SELECT or query statement."
                    }
                },
                "required": ["sql_query"]
            }
        })

    if verify_tool_access(client, "run_code"):
        tools.append({
            "name": "run_code",
            "description": "Runs an arbitrary Python or Shell script inside a secure, containerized sandbox with CPU and memory limits. Only available to admins.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "code": {
                        "type": "string",
                        "description": "Code content to execute."
                    },
                    "language": {
                        "type": "string",
                        "description": "Language interpreter to use.",
                        "enum": ["python", "shell"]
                    }
                },
                "required": ["code", "language"]
            }
        })

    response = {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "tools": tools
        }
    }
    await queue.put(response)

async def handle_tools_call(req_id: Any, params: Dict[str, Any], client: ClientProfile, queue: asyncio.Queue):
    """Executes target tool calls following strict RBAC validation and rate budget deductions."""
    start_time = asyncio.get_event_loop().time()
    tool_name = params.get("name")
    arguments = params.get("arguments", {})

    if not tool_name:
        await queue.put(make_jsonrpc_error(req_id, -32602, "Invalid params: missing tool name."))
        return

    if not verify_tool_access(client, tool_name):
        log_audit(client.client_id, client.role, tool_name, "VIOLATION", 0.0, 0, f"RBAC Denied tool call: {tool_name}")
        await queue.put(make_jsonrpc_error(req_id, 403, f"Forbidden: client role '{client.role}' has no permission to call tool '{tool_name}'."))
        return

    capacity, refill_rate = RATE_LIMIT_CONFIGS.get(client.role, (5, 0.1))
    cost = TOOL_COSTS.get(tool_name, 1)

    allowed, _ = await rate_limiter.check_rate_limit(client.client_id, capacity=capacity, refill_rate=refill_rate, cost=1)
    if not allowed:
        log_audit(client.client_id, client.role, tool_name, "RATE_LIMIT_EXCEEDED", 0.0, 0, "Request rate limit exceeded.")
        await queue.put(make_jsonrpc_error(req_id, 429, "Too many requests. Please slow down."))
        return

    budget_limit = BUDGET_LIMITS.get(client.role, 50)
    allowed, remaining_budget = await rate_limiter.consume_budget(client.client_id, budget_limit=budget_limit, cost=cost)
    if not allowed:
        log_audit(client.client_id, client.role, tool_name, "BUDGET_EXCEEDED", 0.0, 0, f"Session budget exceeded. Remaining: {remaining_budget}, Cost: {cost}")
        await queue.put(make_jsonrpc_error(req_id, 429, f"Session budget exceeded. Requires {cost} tokens, only {remaining_budget} left."))
        return

    result_content = None
    is_error = False
    details = ""

    try:
        if tool_name == "search_vector":
            query_str = arguments.get("query", "")
            limit = int(arguments.get("limit", 3))
            details = f"query='{query_str}'"
            matches = search_knowledge_base(query_str, limit)
            result_content = [{"type": "text", "text": json.dumps(matches, indent=2)}]
            
        elif tool_name == "execute_sql":
            sql_query = arguments.get("sql_query", "")
            details = f"sql='{sql_query}'"
            
            if not verify_sql_safety(client, sql_query):
                log_audit(client.client_id, client.role, tool_name, "VIOLATION", 0.0, cost, f"SQL safety check failed for query: {sql_query}")
                await queue.put(make_jsonrpc_error(req_id, 403, "Forbidden: Security policy violation in SQL query (sensitive columns or write statements blocked)."))
                return
            
            rows = await asyncio.to_thread(execute_query, sql_query)
            result_content = [{"type": "text", "text": json.dumps(rows, indent=2, default=str)}]

        elif tool_name == "run_code":
            code = arguments.get("code", "")
            language = arguments.get("language", "python")
            details = f"lang={language}, code_len={len(code)}"
            
            res = await asyncio.to_thread(sandbox_manager.run_script, code, language)
            
            if res.get("error"):
                is_error = True
                result_content = [{"type": "text", "text": f"Execution Error: {res['error']}"}]
            else:
                out = res.get("stdout", "")
                err = res.get("stderr", "")
                result_content = [
                    {"type": "text", "text": f"Exit Code: {res['exit_code']}\n\nSTDOUT:\n{out}\n\nSTDERR:\n{err}"}
                ]

    except Exception as e:
        is_error = True
        logger.exception(f"Unexpected error executing tool '{tool_name}'")
        result_content = [{"type": "text", "text": f"Internal execution error: {str(e)}"}]

    duration = asyncio.get_event_loop().time() - start_time
    status_str = "ERROR" if is_error else "SUCCESS"
    log_audit(client.client_id, client.role, tool_name, status_str, duration, cost, details)

    response = {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "content": result_content,
            "isError": is_error
        }
    }
    await queue.put(response)

def search_knowledge_base(query: str, limit: int) -> List[Dict[str, Any]]:
    """Helper method doing in-memory mock semantic lookup against static documentation dataset."""
    words = query.lower().split()
    scored_docs = []
    
    for doc in MOCK_KNOWLEDGE_BASE:
        score = 0
        content_lower = doc["content"].lower()
        title_lower = doc["title"].lower()
        
        for word in words:
            if word in title_lower:
                score += 3
            if word in content_lower:
                score += 1
                
        if score > 0:
            scored_docs.append((score, doc))
            
    scored_docs.sort(key=lambda x: x[0], reverse=True)
    results = [doc for _, doc in scored_docs[:limit]]
    
    if not results:
        results = MOCK_KNOWLEDGE_BASE[:limit]
    return results

def make_jsonrpc_error(req_id: Any, code: int, message: str) -> Dict[str, Any]:
    """Formats an standard compliant JSON-RPC 2.0 error block payload."""
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": code,
            "message": message
        }
    }

def log_audit(client_id: str, role: str, tool: str, status: str, duration: float, tokens: int, details: str):
    """Outputs OpenTelemetry compliant structured context log telemetry entry to stdout."""
    logger.info(
        f"[AUDIT] client_id={client_id} | role={role} | tool={tool} | status={status} | "
        f"duration={duration:.3f}s | tokens_spent={tokens} | details={details}"
    )
