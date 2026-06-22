# Plan: Context Switchyard MCP Gateway

We will build a secure, high-performance Model Context Protocol (MCP) gateway. The gateway acts as an SSE (Server-Sent Events) host exposing three tools to AI agents:
1. `execute_sql`: Queries the PostgreSQL database.
2. `run_code`: Executes Python/shell code in an isolated Docker container sandbox.
3. `search_vector`: Performs semantic/vector search (using a lightweight mock/in-memory semantic store or PG database).

All tools will be gated by a custom RBAC (Role-Based Access Control) policy engine and a Redis-backed rate limiter / token bucket system.

---

## 🛠️ Architecture & Components

```mermaid
graph TD
    Client[AI Agent / LLM Client] -->|1. SSE/Post request| Gateway[FastAPI Gateway]
    
    subgraph Gateway Core
        Gateway -->|2. Check Auth & RBAC| Policy[RBAC Policy Engine]
        Gateway -->|3. Caching & Rate Limits| Redis[(Redis)]
        Gateway -->|4. Audit Telemetry| Logging[Audit Log]
    end
    
    subgraph Secured Tools / Resources
        Gateway -->|Route: Query| Postgres[(PostgreSQL Server)]
        Gateway -->|Route: Run Code| Sandbox[Docker Sandbox Manager]
        Gateway -->|Route: Search| VectorMock[Mock Vector Search]
    end
```

### 1. Security & RBAC Policy Engine (`src/rbac.py`)
- Define API key configuration mapping to client profiles.
- Each client profile has:
  - `role`: e.g. `admin`, `analyst`, `read-only`.
  - `allowed_tools`: e.g., `["execute_sql", "search_vector"]` (and optionally `run_code` only for admins).
  - `rate_limit`: Max requests per minute.
  - `token_budget`: Max token budget (virtual cost) per window.
- Simple, robust matching decorator or dependency in FastAPI.

### 2. Rate Limiting & Token Budgeting (`src/rate_limiter.py`)
- Use Redis to implement a classic Token Bucket algorithm.
- Keep track of:
  - **Request rate**: Limit frequency of tool execution calls.
  - **Token consumption budget**: Limit total resource usage or mock LLM token counts per session.
- Gracefully return HTTP 429 when limits are breached.

### 3. Isolated Sandbox Runner (`src/sandbox.py`)
- Python Docker SDK wrapper.
- Connects to host Docker daemon (`/var/run/docker.sock`).
- Executes python code scripts or shell scripts inside a secure, lightweight ephemeral container (e.g. `python:3.11-alpine`).
- Constraints to prevent resource exhaustion:
  - `mem_limit="50m"` (50MB RAM limit).
  - `nano_cpus=500000000` (0.5 CPU limit).
  - `network_disabled=True` (disable egress/ingress).
  - `timeout=5.0` seconds execution timeout.

### 4. FastAPI Server & MCP SSE Transport (`src/gateway.py`)
- Serve `/health` check.
- Expose MCP endpoints:
  - GET `/mcp/sse` to establish SSE stream.
  - POST `/mcp/message` to handle JSON-RPC protocol requests from client.
- Parse JSON-RPC protocol requests:
  - `tools/list`: Return definitions of `execute_sql`, `run_code`, and `search_vector` if allowed by client's RBAC.
  - `tools/call`: Perform auth/RBAC checks, rate limits, invoke the handler, and return the formatted tool response.
- Expose OpenTelemetry-ready audit logging outputted to console/logs (tracking latency, status, role, tokens, client).

---

## 📅 Implementation Steps

- [x] **Step 1**: Write mock data schema and setup script for the Postgres database.
- [x] **Step 2**: Implement the RBAC engine (`src/rbac.py`).
- [x] **Step 3**: Implement the Rate Limiter (`src/rate_limiter.py`).
- [x] **Step 4**: Implement the Docker Sandbox Manager (`src/sandbox.py`).
- [x] **Step 5**: Implement the MCP Server and FastAPI endpoints (`src/gateway.py`).
- [x] **Step 6**: Create test scripts (`tests/test_gateway.py`, `tests/test_sandbox.py`) and verify correctness.
- [x] **Step 7**: Verify the end-to-end containerized setup using Docker Compose.

---

## 🧪 Testing Strategy
- **Unit Tests**: Test the rate limiter using mock Redis, test RBAC using unit tests.
- **Integration Tests**: Verify Sandbox runs under memory and network constraints.
- **End-to-End Tests**: Run local curl queries representing JSON-RPC requests over SSE/POST to mock an agent's interaction.
