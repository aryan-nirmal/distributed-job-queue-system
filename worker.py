import os
import sys
import time
import socket
from core.queue_engine import QueueEngine
from core.tasks import execute_task

class RateLimiter:
    """ponytail: simple token bucket rate limiter for per-worker throttling"""
    def __init__(self, max_rate_per_sec=10):
        self.max_rate = max_rate_per_sec
        self.tokens = max_rate_per_sec
        self.last_refill = time.time()

    def acquire(self):
        now = time.time()
        elapsed = now - self.last_refill
        self.tokens = min(self.max_rate, self.tokens + elapsed * self.max_rate)
        self.last_refill = now
        
        if self.tokens < 1.0:
            sleep_time = (1.0 - self.tokens) / self.max_rate
            time.sleep(max(0.01, sleep_time))
            self.tokens = 0.0
        else:
            self.tokens -= 1.0

def run_worker():
    redis_host = os.getenv("REDIS_HOST", "localhost")
    redis_port = int(os.getenv("REDIS_PORT", 6379))
    worker_id = os.getenv("WORKER_ID", f"worker-{socket.gethostname()}-{os.getpid()}")

    engine = QueueEngine(host=redis_host, port=redis_port)
    rate_limiter = RateLimiter(max_rate_per_sec=15)
    
    processed_count = 0
    last_heartbeat = 0
    print(f"[*] Worker {worker_id} started. Connecting to Redis at {redis_host}:{redis_port}...")

    while True:
        try:
            now = time.time()
            # Send heartbeat every 3 seconds
            if now - last_heartbeat > 3.0:
                engine.record_heartbeat(worker_id, processed_count)
                last_heartbeat = now

            # Throttling check
            rate_limiter.acquire()

            # Pop highest priority task
            task = engine.pop_task(worker_id)
            if not task:
                # Sleep briefly when queue is empty to avoid CPU spinning
                time.sleep(0.1)
                continue


            task_id = task["id"]
            task_type = task["task_type"]
            payload = task.get("payload", {})

            # Execute workload
            try:
                res = execute_task(task_type, payload)
                engine.complete_task(task_id, result=res)
                processed_count += 1
            except Exception as err:
                engine.retry_or_fail_task(task_id, str(err))

        except Exception as e:
            print(f"[Worker Error] {worker_id}: {e}")
            time.sleep(1.0)

if __name__ == "__main__":
    run_worker()
