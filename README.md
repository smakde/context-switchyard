# Context Switchyard

Context Switchyard is a secure, production-grade Model Context Protocol (MCP) gateway designed to expose enterprise data and compute resources safely to agentic workflows. By placing strict Role-Based Access Control (RBAC), Redis-backed rate limiting, and ephemeral sandboxed runtimes at the gateway boundary, it mitigates risk while keeping LLM tool integrations simple and high-performance.

---

## Architecture

```mermaid
graph TD
    Client[AI Agent / LLM Client] -->|1. SSE Request| Gateway[FastAPI Gateway]
    
    subgraph Gateway Core
        Gateway -->|2. Authorize AST & Role| Policy[RBAC Policy Engine]
        Gateway -->|3. Validate Token Budget| Redis[(Redis Token Bucket)]
        Gateway -->|4. Structured Audit Log| Logging[System Logs]
    end
    
    subgraph Secured Tools / Resources
        Gateway -->|Route: Query SELECT| Postgres[(PostgreSQL Server)]
        Gateway -->|Route: Run Code| Sandbox[Docker Sandbox Manager]
        Gateway -->|Route: Search Vector| KB[In-Memory Mock Store]
    end
```

---

## Features

- **Fine-Grained SQL Safety**: Parses SQL query Abstract Syntax Trees (AST) using `sqlglot` to verify read-only constraints, block sensitive column exposure (e.g., `salary`, `ssn`), and prevent multi-statement semicolon chaining.
- **Token-Bucket Rate Limiter**: Leverages Redis Lua scripting for atomic rate checks and daily token budget tracking.
- **Isolated Code Sandboxes**: Creates transient, capability-dropped Docker alpine micro-containers to execute untrusted scripts, with resource limits (50MB RAM, 0.5 CPU, no network).
- **Modern FastAPI Foundation**: Structured using modern FastAPI `lifespan` handlers and thread-pool execution (`asyncio.to_thread`) for blocking DB operations.

---

## Configuration

| Environment Variable | Description | Default |
|----------------------|-------------|---------|
| `REDIS_URL` | Redis connection string for session caches and limiters | `redis://localhost:6379/0` |
| `DATABASE_URL` | PostgreSQL connection string for corporate databases | `postgresql://postgres:postgres@localhost:5432/enterprise` |

---

## Local Development & Testing

### Prerequisite Setup

Install local virtualenv dependencies:
```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### Running Tests

Execute the unit and integration test suite:
```bash
./venv/bin/python -m unittest discover tests
```

### Starting the Stack

Spin up the entire system (Gateway, Redis, Postgres) on Docker Desktop:
```bash
docker compose up -d --build
```
This serves the API gateway on port `8000`. You can verify service readiness via:
```bash
curl http://localhost:8000/health
```
