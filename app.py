import os
import json
import asyncio
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from core.queue_engine import QueueEngine

app = FastAPI(title="Distributed Job Queue Engine API")

redis_host = os.getenv("REDIS_HOST", "localhost")
redis_port = int(os.getenv("REDIS_PORT", 6379))
engine = QueueEngine(host=redis_host, port=redis_port)

# Mount static files for UI
static_dir = os.path.join(os.path.dirname(__file__), "static")
os.makedirs(static_dir, exist_ok=True)
app.mount("/static", StaticFiles(directory=static_dir), name="static")

class TaskRequest(BaseModel):
    task_type: str = Field(default="send_email", example="send_email")
    payload: dict = Field(default_factory=dict, example={"to": "user@example.com"})
    priority: int = Field(default=3, ge=1, le=5, description="Priority rating (1=Low, 5=High)")
    max_retries: int = Field(default=3, ge=0, le=10)

@app.post("/tasks", status_code=202)
def enqueue_task(req: TaskRequest):
    task_id = engine.enqueue_task(
        task_type=req.task_type,
        payload=req.payload,
        priority=req.priority,
        max_retries=req.max_retries
    )
    return {"task_id": task_id, "status": "QUEUED", "priority": req.priority}

@app.get("/tasks/{task_id}")
def get_task_status(task_id: str):
    task_data = engine.r.hgetall(f"task:{task_id}")
    if not task_data:
        raise HTTPException(status_code=404, detail="Task not found")
    return task_data

@app.get("/api/stats")
def get_stats():
    return engine.get_stats()

@app.get("/api/stream")
async def stream_metrics():
    """SSE endpoint serving real-time telemetry updates to UI"""
    async def event_generator():
        while True:
            try:
                stats = engine.get_stats()
                yield f"data: {json.dumps(stats)}\n\n"
            except Exception as e:
                yield f"data: {json.dumps({'error': str(e)})}\n\n"
            await asyncio.sleep(1.0)

    return StreamingResponse(event_generator(), media_type="text/event-stream")

@app.get("/", response_class=HTMLResponse)
def get_dashboard():
    index_path = os.path.join(static_dir, "index.html")
    if os.path.exists(index_path):
        with open(index_path, "r") as f:
            return f.read()
    return "<h1>Distributed Job Queue Dashboard</h1>"
