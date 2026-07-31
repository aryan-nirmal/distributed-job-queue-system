from __future__ import annotations
import json
import time
import uuid
import redis

# ponytail: minimal Redis wrapper using standard Redis primitives (ZSET, HASH)
class QueueEngine:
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
            "error": ""
        }
        
        # Store metadata in Hash and add to Priority ZSET (higher score = popped first)
        pipe = self.r.pipeline()
        pipe.hset(f"task:{task_id}", mapping=task_data)
        pipe.zadd("queue:tasks", {task_id: float(priority)})
        pipe.hincrby("metrics:counters", "enqueued", 1)
        pipe.execute()
        
        return task_id

    def process_delayed_tasks(self):
        """Move due tasks from queue:delayed to queue:tasks."""
        now = time.time()
        # Find tasks in delayed queue where score <= now
        due_tasks = self.r.zrangebyscore("queue:delayed", 0, now)
        for task_id in due_tasks:
            priority = self.r.hget(f"task:{task_id}", "priority") or 3
            pipe = self.r.pipeline()
            pipe.zrem("queue:delayed", task_id)
            pipe.zadd("queue:tasks", {task_id: float(priority)})
            pipe.hset(f"task:{task_id}", "status", "QUEUED")
            pipe.execute()

    def pop_task(self, worker_id: str) -> dict | None:
        self.process_delayed_tasks()
        
        # Atomically pop highest priority task from ZSET
        popped = self.r.zpopmax("queue:tasks")
        if not popped:
            return None
        
        task_id, _ = popped[0]
        task_data = self.r.hgetall(f"task:{task_id}")
        if not task_data:
            return None

        # Update task state to PROCESSING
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
        now = time.time()
        task_data = self.r.hgetall(f"task:{task_id}")
        if not task_data:
            return

        retries = int(task_data.get("retries", 0)) + 1
        max_retries = int(task_data.get("max_retries", 3))

        if retries <= max_retries:
            # Exponential backoff: 2^retries seconds delay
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
        now = time.time()
        data = json.dumps({"last_seen": now, "processed": processed_count})
        self.r.hset("workers:active", worker_id, data)

    def get_stats(self) -> dict:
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

        # Active workers (seen in last 10s)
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

        # Fetch 15 most recent task IDs for dashboard feed
        keys = self.r.keys("task:*")
        recent_tasks = []
        for k in keys[:15]:
            t_data = self.r.hgetall(k)
            if t_data:
                recent_tasks.append(t_data)
        
        # Sort recent tasks by updated_at
        recent_tasks.sort(key=lambda x: float(x.get("updated_at", 0)), reverse=True)

        return {
            "queue_depth": queue_depth,
            "delayed_depth": delayed_depth,
            "counters": counters,
            "workers": active_workers,
            "recent_tasks": recent_tasks[:10]
        }
            "delayed_depth": delayed_depth,
            "counters": counters,
            "workers": active_workers,
            "recent_tasks": recent_tasks
        }
