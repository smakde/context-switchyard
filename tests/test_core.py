import unittest
import asyncio
import sys
import os
from redis.asyncio import Redis

# Adjust path to import src
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.rbac import (
    get_client_by_api_key,
    verify_tool_access,
    verify_sql_safety,
    ClientProfile
)
from src.rate_limiter import RedisTokenBucketRateLimiter

class TestRBAC(unittest.TestCase):
    def test_get_client(self):
        admin = get_client_by_api_key("key_admin_123")
        self.assertIsNotNone(admin)
        self.assertEqual(admin.role, "admin")

        analyst = get_client_by_api_key("key_analyst_456")
        self.assertIsNotNone(analyst)
        self.assertEqual(analyst.role, "analyst")

        read_only = get_client_by_api_key("key_read_only_789")
        self.assertIsNotNone(read_only)
        self.assertEqual(read_only.role, "read_only")

        invalid = get_client_by_api_key("key_fake_key")
        self.assertIsNone(invalid)

    def test_verify_tool_access(self):
        admin = get_client_by_api_key("key_admin_123")
        analyst = get_client_by_api_key("key_analyst_456")
        read_only = get_client_by_api_key("key_read_only_789")

        self.assertTrue(verify_tool_access(admin, "execute_sql"))
        self.assertTrue(verify_tool_access(admin, "run_code"))
        self.assertTrue(verify_tool_access(admin, "search_vector"))

        self.assertTrue(verify_tool_access(analyst, "execute_sql"))
        self.assertFalse(verify_tool_access(analyst, "run_code"))
        self.assertTrue(verify_tool_access(analyst, "search_vector"))

        self.assertFalse(verify_tool_access(read_only, "execute_sql"))
        self.assertFalse(verify_tool_access(read_only, "run_code"))
        self.assertTrue(verify_tool_access(read_only, "search_vector"))

    def test_verify_sql_safety(self):
        admin = get_client_by_api_key("key_admin_123")
        analyst = get_client_by_api_key("key_analyst_456")

        # Admin can do anything
        self.assertTrue(verify_sql_safety(admin, "SELECT salary, ssn FROM employees;"))
        self.assertTrue(verify_sql_safety(admin, "DROP TABLE employees;"))

        # Analyst cannot select salary or ssn
        self.assertFalse(verify_sql_safety(analyst, "SELECT salary FROM employees;"))
        self.assertFalse(verify_sql_safety(analyst, "SELECT ssn FROM employees;"))
        self.assertTrue(verify_sql_safety(analyst, "SELECT name, department, role FROM employees;"))

        # Case-insensitivity and word boundary tests
        self.assertFalse(verify_sql_safety(analyst, "SELECT SALARY FROM employees;"))
        # This contains 'salary' in a different column name, should be allowed
        self.assertTrue(verify_sql_safety(analyst, "SELECT salary_id FROM employees;"))

        # Analyst cannot do destructive operations
        self.assertFalse(verify_sql_safety(analyst, "DROP TABLE employees;"))
        self.assertFalse(verify_sql_safety(analyst, "DELETE FROM employees WHERE id = 1;"))
        self.assertFalse(verify_sql_safety(analyst, "ALTER TABLE employees ADD COLUMN test INT;"))


class TestRateLimiter(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = Redis(host="localhost", port=6379, decode_responses=True)
        self.limiter = RedisTokenBucketRateLimiter(self.redis)
        # Flush redis db for clean test state
        await self.redis.flushdb()

    async def asyncTearDown(self):
        await self.redis.close()

    async def test_rate_limiter_token_bucket(self):
        client_id = "test_client_rate"
        
        # Capacity=5, Refill=1 per second, Cost=1
        # Check first 5 are allowed
        for _ in range(5):
            allowed, remaining = await self.limiter.check_rate_limit(client_id, capacity=5, refill_rate=1.0, cost=1)
            self.assertTrue(allowed)
            
        # 6th should be rejected
        allowed, remaining = await self.limiter.check_rate_limit(client_id, capacity=5, refill_rate=1.0, cost=1)
        self.assertFalse(allowed)

        # Wait 1.1 seconds for 1 token to refill
        await asyncio.sleep(1.1)
        
        allowed, remaining = await self.limiter.check_rate_limit(client_id, capacity=5, refill_rate=1.0, cost=1)
        self.assertTrue(allowed)
        
    async def test_budget_limit(self):
        client_id = "test_client_budget"
        
        # Set a hard budget of 10 tokens
        # Charge 3 tokens per call, run 3 times (9 tokens consumed)
        for _ in range(3):
            allowed, remaining = await self.limiter.consume_budget(client_id, budget_limit=10, cost=3)
            self.assertTrue(allowed)
            
        self.assertEqual(remaining, 1)

        # 4th call requires 3 tokens, only 1 left -> should be rejected
        allowed, remaining = await self.limiter.consume_budget(client_id, budget_limit=10, cost=3)
        self.assertFalse(allowed)
        self.assertEqual(remaining, 1)

        # Reset budget to 10
        await self.limiter.reset_budget(client_id, budget_limit=10)
        allowed, remaining = await self.limiter.consume_budget(client_id, budget_limit=10, cost=3)
        self.assertTrue(allowed)
        self.assertEqual(remaining, 7)

if __name__ == "__main__":
    unittest.main()
