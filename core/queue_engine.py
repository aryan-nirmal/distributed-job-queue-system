from __future__ import annotations
import json
import time
import uuid
import redis


class QueueEngine:
    """Core Redis Task Queue Engine supporting Priority Queueing, 
    Exponential Backoff Retries, and Telemetry Tracking."""
    
    def __init__(self, host="localhost", port=6379, db=0):
        # Use connection pool for thread-safe Redis access
        self.r = redis.Redis(host=host, port=port, db=db, decode_responses=True)

    def enqueue_task(self, task_type: str, payload: dict, priority: int = 3, max_retries: int = 3) -> str:
        task_id = str(uuid.uuid4())
        now = time.time()
        task_data = {
            "id": task_id,
            "task_type": task_type,
            "payload": json.dumps(payload),
            "priority": priority,
            "status": "QUEUED",
            "retries": 0,
            "max_retries": max_retries,
            "created_at": now,
            "updated_at": now,
            "worker_id": "",
            "error": "",
            "result": ""
        }
        
        pipe = self.r.pipeline()
        pipe.hset(f"task:{task_id}", mapping=task_data)
        pipe.zadd("queue:tasks", {task_id: float(priority)})
        pipe.lpush("tasks:history", task_id)
        pipe.ltrim("tasks:history", 0, 199)
        pipe.hincrby("metrics:counters", "enqueued", 1)
        pipe.execute()
        
        return task_id

    def process_delayed_tasks(self):
        """Move due tasks from queue:delayed to queue:tasks based on timestamp."""
        now = time.time()
        due_tasks = self.r.zrangebyscore("queue:delayed", 0, now)
        for task_id in due_tasks:
            priority = self.r.hget(f"task:{task_id}", "priority") or 3
            pipe = self.r.pipeline()
            pipe.zrem("queue:delayed", task_id)
            pipe.zadd("queue:tasks", {task_id: float(priority)})
            pipe.hset(f"task:{task_id}", "status", "QUEUED")
            pipe.execute()

    def pop_task(self, worker_id: str) -> dict | None:
        """Atomically pop the highest priority task available."""
        self.process_delayed_tasks()
        
        popped = self.r.zpopmax("queue:tasks")
        if not popped:
            return None
        
        task_id, _ = popped[0]
        task_data = self.r.hgetall(f"task:{task_id}")
        if not task_data:
            return None

        now = time.time()
        self.r.hset(f"task:{task_id}", mapping={
            "status": "PROCESSING",
            "worker_id": worker_id,
            "updated_at": now
        })
        
        task_data["status"] = "PROCESSING"
        task_data["worker_id"] = worker_id
        task_data["payload"] = json.loads(task_data.get("payload", "{}"))
        return task_data

    def complete_task(self, task_id: str, result: str = "success"):
        """Mark task state as COMPLETED and increment metrics."""
        now = time.time()
        pipe = self.r.pipeline()
        pipe.hset(f"task:{task_id}", mapping={
            "status": "COMPLETED",
            "result": result,
            "updated_at": now
        })
        pipe.hincrby("metrics:counters", "completed", 1)
        pipe.execute()

    def retry_or_fail_task(self, task_id: str, error_msg: str):
        """Schedule task retry with exponential backoff or mark as FAILED."""
        now = time.time()
        task_data = self.r.hgetall(f"task:{task_id}")
        if not task_data:
            return

        retries = int(task_data.get("retries", 0)) + 1
        max_retries = int(task_data.get("max_retries", 3))

        if retries <= max_retries:
            delay = 2 ** retries
            scheduled_time = now + delay
            
            pipe = self.r.pipeline()
            pipe.hset(f"task:{task_id}", mapping={
                "status": "RETRYING",
                "retries": retries,
                "error": error_msg,
                "updated_at": now
            })
            pipe.zadd("queue:delayed", {task_id: scheduled_time})
            pipe.hincrby("metrics:counters", "retried", 1)
            pipe.execute()
        else:
            pipe = self.r.pipeline()
            pipe.hset(f"task:{task_id}", mapping={
                "status": "FAILED",
                "retries": retries,
                "error": error_msg,
                "updated_at": now
            })
            pipe.hincrby("metrics:counters", "failed", 1)
            pipe.execute()

    def record_heartbeat(self, worker_id: str, processed_count: int):
        """Record worker node heartbeat timestamp and task counter."""
        now = time.time()
        data = json.dumps({"last_seen": now, "processed": processed_count})
        self.r.hset("workers:active", worker_id, data)

    def get_stats(self) -> dict:
        """Fetch system-wide queue metrics, worker health, and recent task execution history."""
        now = time.time()
        queue_depth = self.r.zcard("queue:tasks")
        delayed_depth = self.r.zcard("queue:delayed")
        raw_counters = self.r.hgetall("metrics:counters")
        
        counters = {
            "enqueued": int(raw_counters.get("enqueued", 0)),
            "completed": int(raw_counters.get("completed", 0)),
            "failed": int(raw_counters.get("failed", 0)),
            "retried": int(raw_counters.get("retried", 0))
        }

        raw_workers = self.r.hgetall("workers:active")
        active_workers = {}
        for w_id, w_data in raw_workers.items():
            try:
                info = json.loads(w_data)
                if now - info["last_seen"] < 10.0:
                    active_workers[w_id] = {
                        "status": "HEALTHY",
                        "last_seen_ago": round(now - info["last_seen"], 1),
                        "processed": info.get("processed", 0)
                    }
            except Exception:
                pass

        task_ids = self.r.lrange("tasks:history", 0, 99)
        recent_tasks = []
        if task_ids:
            pipe = self.r.pipeline()
            for tid in task_ids:
                pipe.hgetall(f"task:{tid}")
            results = pipe.execute()
            for t_data in results:
                if t_data and "id" in t_data:
                    recent_tasks.append(t_data)

        return {
            "queue_depth": queue_depth,
            "delayed_depth": delayed_depth,
            "counters": counters,
            "workers": active_workers,
            "recent_tasks": recent_tasks
        }
