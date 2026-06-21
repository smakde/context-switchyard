import unittest
import sys
import os

# Adjust path to import src
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.sandbox import DockerSandboxManager

class TestDockerSandbox(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sandbox = DockerSandboxManager()

    def test_run_python_success(self):
        code = "print('Hello, Switchyard!')"
        res = self.sandbox.run_script(code, language="python")
        self.assertEqual(res["exit_code"], 0)
        self.assertEqual(res["stdout"].strip(), "Hello, Switchyard!")
        self.assertEqual(res["stderr"], "")
        self.assertIsNone(res["error"])

    def test_run_python_error(self):
        code = "import sys; print('error output', file=sys.stderr); sys.exit(42)"
        res = self.sandbox.run_script(code, language="python")
        self.assertEqual(res["exit_code"], 42)
        self.assertEqual(res["stderr"].strip(), "error output")

    def test_run_python_syntax_error(self):
        code = "print('hello"
        res = self.sandbox.run_script(code, language="python")
        self.assertNotEqual(res["exit_code"], 0)
        self.assertIn("SyntaxError", res["stderr"])

    def test_run_shell_success(self):
        code = "echo 'Hello Shell'"
        res = self.sandbox.run_script(code, language="shell")
        self.assertEqual(res["exit_code"], 0)
        self.assertEqual(res["stdout"].strip(), "Hello Shell")
        self.assertEqual(res["stderr"], "")

    def test_run_timeout(self):
        code = "import time; time.sleep(10)"
        # Use a short timeout of 2 seconds
        res = self.sandbox.run_script(code, language="python", timeout=2.0)
        self.assertEqual(res["exit_code"], -1)
        self.assertIn("timed out", res["error"])

    def test_network_disabled(self):
        # Python script attempting to connect to external URL should fail
        code = """
import urllib.request
try:
    urllib.request.urlopen("http://8.8.8.8", timeout=2.0)
    print("SUCCESS")
except Exception as e:
    print(f"FAILED: {type(e).__name__}")
"""
        res = self.sandbox.run_script(code, language="python")
        self.assertEqual(res["exit_code"], 0)
        self.assertIn("FAILED", res["stdout"])
        self.assertNotIn("SUCCESS", res["stdout"])

if __name__ == "__main__":
    unittest.main()
