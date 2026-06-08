# Context Switchyard

A secure, high-performance Model Context Protocol (MCP) gateway proxying connection requests between AI agents and enterprise data sources, with built-in RBAC, rate-limiting, and sandboxed code execution.

## Core Features

- **Secure Proxying**: Authenticates LLM/Agent clients and forwards tool execution calls to downstream resources.
- **Role-Based Access Control (RBAC)**: Fine-grained authorization checking if an agent session has permission to call a specific tool, database table, or API.
- **Rate Limiting & Token Budgeting**: Redis-based token bucket rate-limiting per client session to prevent runaway LLM tool loops and high API costs.
- **Sandboxed Execution**: Isolated, containerized sandboxes (via Docker/gVisor) to run agent-generated python or shell scripts safely.
- **OpenTelemetry Audit Logging**: Exposes logs and metrics tracking latency, token usage, tool success/failure, and security violations.

## Architecture

```mermaid
graph TD
    Client[AI Agent / LLM Client] -->|1. SSE/WebSocket Request| Gateway[FastAPI Gateway]
    
    subgraph Gateway Core
        Gateway -->|2. Check Auth & RBAC| Policy[Policy Engine]
        Gateway -->|3. Caching & Rate Limits| Redis[(Redis)]
        Gateway -->|4. Audit Telemetry| Otel[OpenTelemetry Exporter]
    end
    
    subgraph Secured Tools / Resources
        Gateway -->|Route: Query| Postgres[(PostgreSQL Server)]
        Gateway -->|Route: Run Code| Sandbox[Docker Sandbox Manager]
        Gateway -->|Route: Search| VectorDB[(Vector DB)]
    end
```

## Tech Stack

- **API Gateway**: Python 3.11+, FastAPI
- **Session Cache & Rate Limiting**: Redis
- **Security Sandboxing**: Docker API (running python/bash in isolated alpine containers)
- **Database**: PostgreSQL (mock enterprise target)
- **Containerization**: Docker & Docker Compose

## Project Structure

```text
context-switchyard/
├── Dockerfile.gateway
├── docker-compose.yml
├── README.md
├── src/
│   ├── __init__.py
│   ├── gateway.py        # FastAPI server & route handlers
│   ├── rbac.py           # Permissions policy verification
│   ├── rate_limiter.py   # Redis token bucket implementation
│   └── sandbox.py        # Docker SDK manager for micro-containers
├── tests/
│   ├── test_gateway.py
│   └── test_sandbox.py
└── requirements.txt
```

## Quick Start (Containerized)

Everything is configured to run inside containerized services using Docker Compose.

### 1. Build and Run the Stack

```bash
docker compose up -d --build
```

This starts:
- **Gateway**: Serves the secured MCP endpoint on `http://localhost:8000`
- **Redis**: Caches session rates and tokens on port `6379`
- **Postgres**: Enterprise mock database on port `5432`

### 2. Verify Services

Check the health endpoints of the gateway:

```bash
curl http://localhost:8000/health
```

---

## Starter Draft Files

### `Dockerfile.gateway`

```dockerfile
FROM python:3.11-slim

WORKDIR /app

# Install system dependencies (including Docker CLI if gateway interacts with host Docker daemon)
RUN apt-get update && apt-get install -y \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/

EXPOSE 8000

CMD ["uvicorn", "src.gateway:app", "--host", "0.0.0.0", "--port", "8000"]
```

### `docker-compose.yml`

```yaml
version: '3.8'

services:
  gateway:
    build:
      context: .
      dockerfile: Dockerfile.gateway
    ports:
      - "8000:8000"
    environment:
      - REDIS_URL=redis://redis:6379/0
      - DATABASE_URL=postgresql://postgres:postgres@db:5432/enterprise
    volumes:
      # Mount host docker socket to allow the gateway container to spin up sibling code-run sandboxes
      - /var/run/docker.sock:/var/run/docker.sock
    depends_on:
      - redis
      - db

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  db:
    image: postgres:15-alpine
    ports:
      - "5432:5432"
    environment:
      - POSTGRES_USER=postgres
      - POSTGRES_PASSWORD=postgres
      - POSTGRES_DB=enterprise
```

### `requirements.txt`

```text
fastapi>=0.100.0
uvicorn[standard]>=0.22.0
redis>=5.0.0
docker>=6.1.0
psycopg2-binary>=2.9.0
pydantic-settings>=2.0.0
```
