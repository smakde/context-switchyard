import base64
import time
import logging
import docker
from docker.errors import ImageNotFound, APIError
from typing import Dict, Any

logger = logging.getLogger(__name__)

class DockerSandboxManager:
    """
    Manages ephemeral, constrained Docker containers to execute untrusted scripts safely.
    
    Enforces strict security profiles including CPU shares, memory caps, network disablement,
    capability drops, and privilege escalation prevention.
    """
    
    def __init__(self, image_python: str = "python:3.11-alpine", image_shell: str = "alpine:latest"):
        self.image_python = image_python
        self.image_shell = image_shell
        try:
            self.client = docker.from_env()
        except Exception as e:
            logger.error(f"Failed to initialize Docker SDK client: {e}")
            self.client = None

    def run_script(self, code: str, language: str = "python", timeout: float = 5.0) -> Dict[str, Any]:
        """
        Runs the provided script in an isolated Docker container with strict constraints.
        
        Args:
            code: The source code or script to execute.
            language: The programming language runtime ('python' or 'shell').
            timeout: Maximum allowed execution time in seconds.
            
        Returns:
            A dictionary containing exit_code, stdout, stderr, error, and execution duration.
        """
        if not self.client:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": "Docker engine socket is inaccessible.",
                "duration": 0.0
            }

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
                "error": f"Unsupported execution language: {language}",
                "duration": 0.0
            }

        # Encode code in base64 to prevent shell escaping and injection bypasses
        encoded_code = base64.b64encode(code.encode("utf-8")).decode("utf-8")
        command = ["sh", "-c", f"echo {encoded_code} | base64 -d | {interpreter}"]

        container = None
        start_time = time.time()
        
        try:
            try:
                container = self.client.containers.create(
                    image=image,
                    command=command,
                    network_disabled=True,
                    mem_limit="50m",
                    nano_cpus=500000000,
                    cap_drop=["ALL"],
                    security_opt=["no-new-privileges:true"],
                )
            except ImageNotFound:
                logger.info(f"Image '{image}' not found locally. Attempting to pull...")
                self.client.images.pull(image)
                container = self.client.containers.create(
                    image=image,
                    command=command,
                    network_disabled=True,
                    mem_limit="50m",
                    nano_cpus=500000000,
                    cap_drop=["ALL"],
                    security_opt=["no-new-privileges:true"],
                )
            container.start()

            # Poll for container exit state to enforce timeout limits
            elapsed = 0.0
            while elapsed < timeout:
                container.reload()
                if container.status == "exited":
                    break
                time.sleep(0.1)
                elapsed = time.time() - start_time

            container.reload()
            if container.status != "exited":
                try:
                    container.kill()
                except APIError as e:
                    logger.debug(f"Failed to kill container (likely already terminated): {e}")
                return {
                    "exit_code": -1,
                    "stdout": "",
                    "stderr": "",
                    "error": f"Execution timed out after exceeding limit of {timeout}s.",
                    "duration": elapsed
                }

            result = container.wait()
            exit_code = result.get("StatusCode", 0)
            
            stdout = container.logs(stdout=True, stderr=False).decode("utf-8", errors="replace")
            stderr = container.logs(stdout=False, stderr=True).decode("utf-8", errors="replace")
            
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
                "error": f"Sandbox image '{image}' not present.",
                "duration": time.time() - start_time
            }
        except APIError as e:
            return {
                "exit_code": -1,
                "stdout": "",
                "stderr": "",
                "error": f"Docker API connection error: {e}",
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
            if container:
                try:
                    container.remove(force=True)
                except APIError as e:
                    logger.debug(f"Failed to force remove container: {e}")
