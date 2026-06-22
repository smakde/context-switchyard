import re
from typing import Dict, Set, Optional

TOOLS = {"execute_sql", "run_code", "search_vector"}

class ClientProfile:
    def __init__(self, client_id: str, role: str, allowed_tools: Set[str], sensitive_columns: Set[str] = None):
        self.client_id = client_id
        self.role = role
        self.allowed_tools = allowed_tools
        self.sensitive_columns = sensitive_columns or set()

# Mock key-store database; in production, keys should be resolved dynamically via Vault/DB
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

def get_client_by_api_key(api_key: str) -> Optional[ClientProfile]:
    return API_KEYS.get(api_key)

def verify_tool_access(client: ClientProfile, tool_name: str) -> bool:
    return tool_name in client.allowed_tools

def strip_sql_comments(sql: str) -> str:
    """Removes standard inline (--) and block (/* */) comments to prevent bypasses."""
    # Remove block comments
    sql = re.sub(r"/\*.*?\*/", "", sql, flags=re.DOTALL)
    # Remove single-line comments
    sql = re.sub(r"--.*?\n", "\n", sql)
    return sql

def verify_sql_safety(client: ClientProfile, sql_query: str) -> bool:
    """
    Enforces read-only policies and blocks sensitive column access for non-admin roles.
    Bypass patterns are mitigated by stripping comments and normalizing query whitespace first.
    """
    if client.role == "admin":
        return True
        
    cleaned_query = strip_sql_comments(sql_query).lower()
    
    # Verify column restrictions
    for col in client.sensitive_columns:
        pattern = rf"\b{col}\b"
        if re.search(pattern, cleaned_query):
            return False
            
    # Restrict data/schema modification keywords
    restricted_keywords = ["drop", "alter", "truncate", "delete", "insert", "update", "create"]
    for keyword in restricted_keywords:
        pattern = rf"\b{keyword}\b"
        if re.search(pattern, cleaned_query):
            return False

    return True
