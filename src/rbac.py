import logging
from typing import Dict, Set, Optional
import sqlglot
from sqlglot import exp

logger = logging.getLogger(__name__)

TOOLS = {"execute_sql", "run_code", "search_vector"}

class ClientProfile:
    """Represents a client profile with role, allowed tools, and sensitive column boundaries."""
    def __init__(self, client_id: str, role: str, allowed_tools: Set[str], sensitive_columns: Set[str] = None):
        self.client_id = client_id
        self.role = role
        self.allowed_tools = allowed_tools
        self.sensitive_columns = sensitive_columns or set()

# Mock key-store database; keys map to ClientProfile instances defining their RBAC boundaries
API_KEYS: Dict[str, ClientProfile] = {
    "key_admin_123": ClientProfile(
        client_id="admin_client",
        role="admin",
        allowed_tools={"execute_sql", "run_code", "search_vector"}
    ),
    "key_analyst_456": ClientProfile(
        client_id="analyst_client",
        role="analyst",
        allowed_tools={"execute_sql", "search_vector"},
        sensitive_columns={"salary", "ssn"}
    ),
    "key_read_only_789": ClientProfile(
        client_id="read_only_client",
        role="read_only",
        allowed_tools={"search_vector"},
        sensitive_columns={"salary", "ssn"}
    )
}

TABLE_SENSITIVE_COLUMNS = {
    "employees": {"salary", "ssn"}
}

def get_client_by_api_key(api_key: str) -> Optional[ClientProfile]:
    """Resolves API key to a ClientProfile or returns None if unauthorized."""
    return API_KEYS.get(api_key)

def verify_tool_access(client: ClientProfile, tool_name: str) -> bool:
    """Verifies if the resolved client has permission to run the requested tool."""
    return tool_name in client.allowed_tools

def verify_sql_safety(client: ClientProfile, sql_query: str) -> bool:
    """
    Validates safety of the SQL query against client RBAC rules using AST analysis.
    
    This function parses the SQL query into an Abstract Syntax Tree (AST) using `sqlglot`.
    It enforces that:
    1. Only read-only operations (SELECT) are permitted.
    2. Exactly one statement is present in the query string to prevent semicolon chaining.
    3. The query does not explicitly reference columns defined in the client's sensitive columns list.
    4. Suffix wildcards (e.g. SELECT *) are rejected if they query tables containing sensitive data.
    """
    if client.role == "admin":
        return True

    try:
        statements = sqlglot.parse(sql_query)
    except Exception as e:
        logger.warning(f"SQL parsing failed during safety check: {e}")
        return False

    if len(statements) != 1:
        logger.warning(f"Rejected multi-statement SQL execution request (found {len(statements)} statements)")
        return False

    parsed = statements[0]
    if not isinstance(parsed, exp.Select):
        logger.warning(f"Rejected non-SELECT statement execution request of type {type(parsed)}")
        return False

    # Audit column node identifiers
    for col in parsed.find_all(exp.Column):
        if col.name.lower() in client.sensitive_columns:
            logger.warning(f"Rejected query: client {client.client_id} attempted to access sensitive column '{col.name}'")
            return False

    # Reject wildcard (Star) usage on tables with sensitive columns
    stars = list(parsed.find_all(exp.Star))
    if stars:
        for table in parsed.find_all(exp.Table):
            if table.name.lower() in TABLE_SENSITIVE_COLUMNS:
                logger.warning(f"Rejected wildcard query: client {client.client_id} attempted SELECT * on sensitive table '{table.name}'")
                return False

    return True
