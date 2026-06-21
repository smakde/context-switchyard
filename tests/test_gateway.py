import unittest
import asyncio
import sys
import os
import json
import httpx
import threading
import uvicorn
import socket
import time

# Adjust path to import src
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.gateway import app

def get_free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("", 0))
    port = s.getsockname()[1]
    s.close()
    return port

class UvicornServer(threading.Thread):
    def __init__(self, app, host="127.0.0.1", port=8000):
        super().__init__()
        self.app = app
        self.host = host
        self.port = port
        self.config = uvicorn.Config(self.app, host=self.host, port=self.port, log_level="warning")
        self.server = uvicorn.Server(self.config)

    def run(self):
        self.server.run()

    def stop(self):
        self.server.should_exit = True

class TestGateway(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        # Point Redis to local instance for testing
        os.environ["REDIS_URL"] = "redis://localhost:6379/0"
        
        cls.port = get_free_port()
        cls.base_url = f"http://127.0.0.1:{cls.port}"
        
        # Start uvicorn background server
        cls.server_thread = UvicornServer(app, host="127.0.0.1", port=cls.port)
        cls.server_thread.daemon = True
        cls.server_thread.start()
        
        # Wait a moment for server to spin up
        time.sleep(1.0)

    @classmethod
    def tearDownClass(cls):
        cls.server_thread.stop()
        cls.server_thread.join(timeout=2.0)

    async def test_health_check(self):
        async with httpx.AsyncClient(base_url=self.base_url) as client:
            res = await client.get("/health")
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.json(), {"status": "healthy", "service": "context-switchyard"})

    async def test_sse_auth_missing(self):
        async with httpx.AsyncClient(base_url=self.base_url) as client:
            res = await client.get("/mcp/sse")
            self.assertEqual(res.status_code, 401)
            self.assertIn("Missing API key", res.json()["detail"])

    async def test_sse_auth_invalid(self):
        async with httpx.AsyncClient(base_url=self.base_url) as client:
            res = await client.get("/mcp/sse", headers={"X-API-Key": "invalid_key"})
            self.assertEqual(res.status_code, 403)
            self.assertIn("Invalid API key", res.json()["detail"])

    async def test_mcp_flow_admin(self):
        headers = {"X-API-Key": "key_admin_123"}
        
        async with httpx.AsyncClient(base_url=self.base_url, timeout=10.0) as client:
            session_id = None
            post_url = None
            received_messages = []
            
            # Read first lines of SSE stream in a background task
            async def read_stream():
                nonlocal session_id, post_url
                try:
                    async with client.stream("GET", "/mcp/sse", headers=headers) as response:
                        lines = []
                        async for line in response.aiter_lines():
                            if line:
                                lines.append(line)
                                
                                # Parse endpoint once we get it
                                if len(lines) >= 2 and post_url is None:
                                    data_line = [l for l in lines if l.startswith("data:")][0]
                                    relative_post_url = data_line.replace("data:", "").strip()
                                    post_url = f"{self.base_url}{relative_post_url}"
                                    session_id = post_url.split("session_id=")[1]
                                
                                # Parse any message events
                                if line.startswith("data:") and post_url is not None:
                                    data_str = line.replace("data:", "").strip()
                                    if data_str.startswith("{"):
                                        try:
                                            msg = json.loads(data_str)
                                            received_messages.append(msg)
                                        except Exception:
                                            pass
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    import traceback
                    print("Error in admin read_stream:", e)
                    traceback.print_exc()

            stream_task = asyncio.create_task(read_stream())
            
            # Wait for post_url to be populated by stream handler
            for _ in range(30):
                if post_url:
                    break
                await asyncio.sleep(0.1)
                
            self.assertIsNotNone(post_url)
            self.assertIsNotNone(session_id)

            # Call tools/list via POST
            list_payload = {
                "jsonrpc": "2.0",
                "id": "req-1",
                "method": "tools/list"
            }
            post_res = await client.post(post_url, json=list_payload)
            self.assertEqual(post_res.status_code, 200)

            # Helper to wait for specific response
            async def wait_for_response(req_id, timeout_secs=2.0):
                for _ in range(int(timeout_secs * 10)):
                    for msg in received_messages:
                        if msg.get("id") == req_id:
                            return msg
                    await asyncio.sleep(0.1)
                return None

            sse_response = await wait_for_response("req-1")
            self.assertIsNotNone(sse_response)
            self.assertEqual(sse_response["id"], "req-1")
            tools = sse_response["result"]["tools"]
            tool_names = [t["name"] for t in tools]
            self.assertIn("search_vector", tool_names)
            self.assertIn("execute_sql", tool_names)
            self.assertIn("run_code", tool_names)

            # Call tools/call on search_vector
            call_payload = {
                "jsonrpc": "2.0",
                "id": "req-2",
                "method": "tools/call",
                "params": {
                    "name": "search_vector",
                    "arguments": {
                        "query": "Remote work policy",
                        "limit": 1
                    }
                }
            }
            post_res = await client.post(post_url, json=call_payload)
            self.assertEqual(post_res.status_code, 200)

            sse_response = await wait_for_response("req-2")
            self.assertIsNotNone(sse_response)
            self.assertEqual(sse_response["id"], "req-2")
            content = sse_response["result"]["content"][0]["text"]
            self.assertIn("Remote Work Policy", content)

            # Clean up background stream
            stream_task.cancel()
            await asyncio.gather(stream_task, return_exceptions=True)

    async def test_mcp_flow_analyst(self):
        headers = {"X-API-Key": "key_analyst_456"}
        
        async with httpx.AsyncClient(base_url=self.base_url, timeout=10.0) as client:
            session_id = None
            post_url = None
            received_messages = []
            
            async def read_stream():
                nonlocal session_id, post_url
                try:
                    async with client.stream("GET", "/mcp/sse", headers=headers) as response:
                        lines = []
                        async for line in response.aiter_lines():
                            if line:
                                lines.append(line)
                            if len(lines) >= 2 and post_url is None:
                                data_line = [l for l in lines if l.startswith("data:")][0]
                                relative_post_url = data_line.replace("data:", "").strip()
                                post_url = f"{self.base_url}{relative_post_url}"
                                session_id = post_url.split("session_id=")[1]
                                
                            if line.startswith("data:") and post_url is not None:
                                data_str = line.replace("data:", "").strip()
                                if data_str.startswith("{"):
                                    try:
                                        msg = json.loads(data_str)
                                        received_messages.append(msg)
                                    except Exception:
                                        pass
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    import traceback
                    print("Error in analyst read_stream:", e)
                    traceback.print_exc()

            stream_task = asyncio.create_task(read_stream())
            
            for _ in range(30):
                if post_url:
                    break
                await asyncio.sleep(0.1)
                
            self.assertIsNotNone(post_url)

            # Call tools/list
            list_payload = {
                "jsonrpc": "2.0",
                "id": "req-3",
                "method": "tools/list"
            }
            await client.post(post_url, json=list_payload)
            
            async def wait_for_response(req_id, timeout_secs=2.0):
                for _ in range(int(timeout_secs * 10)):
                    for msg in received_messages:
                        if msg.get("id") == req_id:
                            return msg
                    await asyncio.sleep(0.1)
                return None

            sse_response = await wait_for_response("req-3")
            self.assertIsNotNone(sse_response)
            tools = sse_response["result"]["tools"]
            tool_names = [t["name"] for t in tools]
            self.assertIn("search_vector", tool_names)
            self.assertIn("execute_sql", tool_names)
            self.assertNotIn("run_code", tool_names)

            # Call tools/call on run_code (should fail RBAC)
            call_code_payload = {
                "jsonrpc": "2.0",
                "id": "req-4",
                "method": "tools/call",
                "params": {
                    "name": "run_code",
                    "arguments": {
                        "code": "print('hello')",
                        "language": "python"
                    }
                }
            }
            await client.post(post_url, json=call_code_payload)
            
            sse_response = await wait_for_response("req-4")
            self.assertIsNotNone(sse_response)
            self.assertIn("error", sse_response)
            self.assertEqual(sse_response["error"]["code"], 403)
            self.assertIn("Forbidden", sse_response["error"]["message"])

            # Call tools/call on execute_sql with sensitive column (should fail SQL safety)
            call_sql_payload = {
                "jsonrpc": "2.0",
                "id": "req-5",
                "method": "tools/call",
                "params": {
                    "name": "execute_sql",
                    "arguments": {
                        "sql_query": "SELECT salary FROM employees;"
                    }
                }
            }
            await client.post(post_url, json=call_sql_payload)
            
            sse_response = await wait_for_response("req-5")
            self.assertIsNotNone(sse_response)
            self.assertIn("error", sse_response)
            self.assertEqual(sse_response["error"]["code"], 403)
            self.assertIn("Security policy violation", sse_response["error"]["message"])

            # Clean up background stream
            stream_task.cancel()
            await asyncio.gather(stream_task, return_exceptions=True)

if __name__ == "__main__":
    unittest.main()
