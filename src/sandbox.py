import base64
import time
import logging
import docker
from docker.errors import ContainerError, ImageNotFound, APIError
from typing import Dict, Any

logger = logging.getLogger(__name__)

class DockerSandboxManager:
    """
    Manages isolated containerized execution of Python and Shell scripts.
    Applies strict CPU, memory, network, and timeout constraints.
    """
    def __init__(self, image_python: str = "python:3.11-alpine", image_shell: str = "alpine:latest"):
        self.image_python = image_python
        self.image_shell = image_shell
        try:
            self.client = docker.from_env()
        except Exception as e:
            logger.error(f"Failed to initialize Docker client: {e}")
            self.client = None

    def run_script(self, code: str, language: str = "python", timeout: float = 5.0) -> Dict[str, Any]:
        """
        Runs a script inside a sandboxed container.
        
        Args:
            code (str): The code content to execute.
            language (str): 'python' or 'shell'.
            timeout (float): Max execution time in seconds.
            
        Returns:
            Dict[str, Any]: {
                "exit_code": int,
                "stdout": str,
                "stderr": str,
                "error": Optional[str],
                "duration": float
            }
        """
        if not self.client:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": "Docker daemon is not accessible or client initialization failed.",
                "duration": 0.0
            }

        # Select image and runner base command
        if language.lower() == "python":
            image = self.image_python
            interpreter = "python"
        elif language.lower() in ("shell", "bash", "sh"):
            image = self.image_shell
            interpreter = "sh"
        else:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": f"Unsupported language: {language}",
                "duration": 0.0
            }

        # Encode code as base64 to prevent shell escape vulnerability or quoting issues
        encoded_code = base64.b64encode(code.encode("utf-8")).decode("utf-8")
        command = ["sh", "-c", f"echo {encoded_code} | base64 -d | {interpreter}"]

        container = None
        start_time = time.time()
        
        try:
            # Create the container with resource limits and no network
            container = self.client.containers.create(
                image=image,
                command=command,
                network_disabled=True,
                mem_limit="50m",            # Max 50MB RAM
                nano_cpus=500000000,        # Max 0.5 CPU
                cap_drop=["ALL"],           # Remove all capabilities
                security_opt=["no-new-privileges:true"],
            )

            # Start container
            container.start()

            # Wait for container execution with timeout
            # We poll status until container finishes or timeout is reached
            elapsed = 0.0
            while elapsed < timeout:
                container.reload()
                if container.status == "exited":
                    break
                time.sleep(0.1)
                elapsed = time.time() - start_time

            container.reload()
            if container.status != "exited":
                # Timeout occurred, force kill
                try:
                    container.kill()
                except Exception:
                    pass
                return {
                    "exit_code": -1,
                    "stdout": "",
                    "stderr": "",
                    "error": f"Execution timed out after {timeout} seconds.",
                    "duration": elapsed
                }

            # Retrieve execution results
            result = container.wait()
            exit_code = result.get("StatusCode", 0)
            
            stdout = container.logs(stdout=True, stderr=False).decode("utf-8")
            stderr = container.logs(stdout=False, stderr=True).decode("utf-8")
            
            return {
                "exit_code": exit_code,
                "stdout": stdout,
                "stderr": stderr,
                "error": None,
                "duration": time.time() - start_time
            }

        except ImageNotFound:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": f"Docker image '{image}' not found on host.",
                "duration": time.time() - start_time
            }
        except APIError as e:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": f"Docker API error: {e}",
                "duration": time.time() - start_time
            }
        except Exception as e:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": f"Unexpected execution error: {e}",
                "duration": time.time() - start_time
            }
        finally:
            # Clean up container
            if container:
                try:
                    container.remove(force=True)
                except Exception:
                    pass
