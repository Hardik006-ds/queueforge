"""Create jobs at a steady rate. Run it with: python scripts/load_test.py"""

from locust import HttpUser, constant_throughput, task


class JobCreator(HttpUser):
    # Each simulated user sends 5 requests per second, so 10 users make 50 per second
    wait_time = constant_throughput(5)

    @task
    def create_job(self):
        self.client.post("/jobs", json={"type": "echo", "payload": {"msg": "load test"}})
