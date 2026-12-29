"""Start a separate copy of queueforge for experiments.

It has its own containers, ports and Redis volume, so experiments never touch the jobs in
the normal project. Uses only the Python standard library, so it runs without installing
anything.
"""

import json
import os
import subprocess
import urllib.request
from pathlib import Path

PROJECT_FOLDER = Path(__file__).resolve().parent.parent
API_PORT = 8001
REDIS_PORT = 6380
# Short, so a crashed worker is noticed quickly. The normal default is 30.
LEASE_SECONDS = 5


class Stack:
    def __init__(self, name: str) -> None:
        self.name = name

    def compose(self, *args: str, stdin: str | None = None) -> str:
        """Run a docker compose command for this copy and return what it printed."""
        environment = {
            **os.environ,
            "API_PORT": str(API_PORT),
            "REDIS_PORT": str(REDIS_PORT),
            "LEASE_SECONDS": str(LEASE_SECONDS),
        }
        finished = subprocess.run(
            ["docker", "compose", "-p", self.name, *args],
            cwd=PROJECT_FOLDER,
            env=environment,
            input=stdin,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        if finished.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{finished.stderr}")
        return finished.stdout

    def start(self, workers: int) -> None:
        self.compose("up", "-d", "--build", "--wait", "--scale", f"worker={workers}")

    def scale(self, workers: int) -> None:
        self.compose("up", "-d", "--wait", "--scale", f"worker={workers}")

    def remove(self) -> None:
        """Delete this copy, including its Redis data and the images built for it."""
        self.compose("--profile", "*", "down", "--volumes", "--rmi", "local")

    def redis(self, *commands: str) -> list[str]:
        """Run redis-cli commands and return one line of output for each."""
        output = self.compose("exec", "-T", "redis", "redis-cli", stdin="\n".join(commands))
        return output.splitlines()

    def python(self, script: str, *args: str) -> str:
        """Run a Python script inside the API container, next to Redis."""
        code = (PROJECT_FOLDER / "scripts" / script).read_text(encoding="utf-8")
        return self.compose("exec", "-T", "api", "python", "-", *args, stdin=code)

    def create_job(self, body: dict) -> dict:
        request = urllib.request.Request(
            f"http://localhost:{API_PORT}/jobs",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.load(response)

    def kill_worker(self, container_id: str) -> None:
        """kill -9: the worker gets no chance to clean up."""
        subprocess.run(
            ["docker", "kill", "--signal", "KILL", container_id],
            check=True,
            capture_output=True,
        )
