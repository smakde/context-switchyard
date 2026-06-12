import re
from typing import Dict, List, Set, Optional

# Define available tools
TOOLS = {"execute_sql", "run_code", "search_vector"}

# Define client profile structure
class ClientProfile:
    def __init__(self, client_id: str, role: str, allowed_tools: Set[str], sensitive_columns: Set[str] = None):
        self.client_id = client_id
        self.role = role
        self.allowed_tools = allowed_tools
        self.sensitive_columns = sensitive_columns or set()

# In-memory mock API Key database (normally loaded from vault/DB)
API_KEYS: Dict[str, ClientProfile] = {
    "key_admin_123": ClientProfile(
        client_id="admin_client",
        role="admin",
        allowed_tools={"execute_sql", "run_code", "search_vector"},
        sensitive_columns=set()  # Admin can access everything
    ),
    "key_analyst_456": ClientProfile(
        client_id="analyst_client",
        role="analyst",
        allowed_tools={"execute_sql", "search_vector"},
        sensitive_columns={"salary", "ssn"}  # Block access to these columns in SQL
    ),
    "key_read_only_789": ClientProfile(
        client_id="read_only_client",
        role="read_only",
        allowed_tools={"search_vector"},
        sensitive_columns={"salary", "ssn"}
    )
}

def get_client_by_api_key(api_key: str) -> Optional[ClientProfile]:
    """Retrieve client profile corresponding to the given API key."""
    return API_KEYS.get(api_key)

def verify_tool_access(client: ClientProfile, tool_name: str) -> bool:
    """Check if the client has permission to call a specific tool."""
    return tool_name in client.allowed_tools

def verify_sql_safety(client: ClientProfile, sql_query: str) -> bool:
    """
    Validates SQL safety. If the user is not an admin, we block queries that access 
    sensitive columns (like salary or ssn) or attempt destructive write queries unless permitted.
    """
    if client.role == "admin":
        return True
        
    # Check for sensitive columns using a regex
    query_lower = sql_query.lower()
    for col in client.sensitive_columns:
        # Match columns with word boundaries to avoid false positives (e.g., 'salary_id')
        pattern = rf"\b{col}\b"
        if re.search(pattern, query_lower):
            return False
            
    # For analysts, restrict write/destructive operations (e.g. DROP, ALTER, TRUNCATE)
    destructive_keywords = ["drop", "alter", "truncate", "delete"]
    for keyword in destructive_keywords:
        pattern = rf"\b{keyword}\b"
        if re.search(pattern, query_lower):
            return False

    return True
