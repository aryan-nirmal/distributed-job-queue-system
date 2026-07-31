# Distributed Task Queue System

A high-performance, fault-tolerant distributed task queue engine built with **Python**, **FastAPI**, **Redis**, and **Docker**. Designed to process 500+ tasks/minute across horizontally scaled worker nodes with priority scheduling, exponential backoff retries, per-worker rate limiting, and real-time telemetry.

---

## Key Features

- **Priority Queue Scheduling**: Uses Redis Sorted Sets (`ZSET`) to ensure high-priority tasks (e.g., P5) execute before lower-priority tasks.
- **Exponential Backoff Retry Logic**: Automatic retry scheduling ($2^{\text{retry\_count}}$ seconds delay) for transient failures, moving tasks to a delayed queue before re-enqueueing.
- **Per-Worker Rate Limiting**: Built-in token bucket algorithm preventing worker nodes from overwhelming downstream services or APIs.
- **Horizontal Container Scaling**: Docker Compose setup supporting $N$ worker container replicas (`docker-compose up --scale worker=4`).
- **Real-Time SSE Telemetry Dashboard**: Live monitoring web UI powered by FastAPI Server-Sent Events (SSE), streaming queue depth, container heartbeats, completion rates, and historical logs without page reloads.

---

## System Architecture

```
                    +---------------------------------------+
                    |          FastAPI Web Producer         |
                    |  (POST /tasks, GET /api/stream, UI)   |
                    +-------------------+-------------------+
                                        |
                                        v
                    +-------------------+-------------------+
                    |         Redis Broker & Store          |
                    | - Priority ZSET (queue:tasks)         |
                    | - Delayed  ZSET (queue:delayed)       |
                    | - Task Metadata (task:<uuid>)         |
                    | - Task History  (tasks:history)       |
                    | - Heartbeats    (workers:active)      |
                    +-------------------+-------------------+
                                        |
          +-----------------+-----------+-----------+-----------------+
          |                 |                       |                 |
          v                 v                       v                 v
    +-----------+     +-----------+           +-----------+     +-----------+
    | Worker 1  |     | Worker 2  |           | Worker 3  |     | Worker 4  |
    +-----------+     +-----------+           +-----------+     +-----------+
```

---

## Tech Stack & Prerequisites

- **Language**: Python 3.11+
- **API Framework**: FastAPI & Uvicorn
- **Storage / Broker**: Redis 7+
- **Containerization**: Docker & Docker Compose
- **Frontend**: HTML5 / CSS3 / Vanilla JS (Server-Sent Events)

---

## Installation & Quickstart

### Option 1: Running with Docker Compose (Recommended)

1. Clone the repository:
   ```bash
   git clone https://github.com/aryan-nirmal/distributed-job-queue.git
   cd distributed-job-queue
   ```

2. Spin up Redis, Web API, and 4 horizontally scaled workers:
   ```bash
   docker-compose up --build --scale worker=4
   ```

3. Open your browser and navigate to:
   ```
   http://localhost:8000
   ```

---

### Option 2: Local Installation (Manual Setup)

1. Install Redis on your machine:
   ```bash
   # macOS (Homebrew)
   brew install redis
   brew services start redis
   ```

2. Set up a Python virtual environment and install dependencies:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

3. Start worker processes (e.g., in separate terminal tabs or background):
   ```bash
   WORKER_ID=worker-1 python worker.py &
   WORKER_ID=worker-2 python worker.py &
   WORKER_ID=worker-3 python worker.py &
   WORKER_ID=worker-4 python worker.py &
   ```

4. Launch the FastAPI server:
   ```bash
   uvicorn app:app --host 0.0.0.0 --port 8000
   ```

---

## API Reference

### 1. Enqueue Task
- **Endpoint**: `POST /tasks`
- **Headers**: `Content-Type: application/json`
- **Request Body**:
  ```json
  {
    "task_type": "send_email",
    "payload": { "to": "user@example.com" },
    "priority": 5,
    "max_retries": 3
  }
  ```
- **Response** (`202 Accepted`):
  ```json
  {
    "task_id": "83c116be-e33b-4bd8-aa10-11141552f6c4",
    "status": "QUEUED",
    "priority": 5
  }
  ```

### 2. Fetch Task Status
- **Endpoint**: `GET /tasks/{task_id}`
- **Response**:
  ```json
  {
    "id": "83c116be-e33b-4bd8-aa10-11141552f6c4",
    "status": "COMPLETED",
    "worker_id": "worker-1",
    "retries": "0",
    "result": "Email sent successfully to user@example.com"
  }
  ```

### 3. Real-Time Telemetry Stream
- **Endpoint**: `GET /api/stream`
- **Type**: `text/event-stream` (Server-Sent Events)

---

## Load Testing & Benchmarking

Included is a concurrent load generator script (`load_test.py`) to verify queue throughput under load:

```bash
python load_test.py
```

Sample output:
```
🚀 Starting Benchmark: Sending 250 tasks with concurrency=20...
✅ Finished! Sent 250/250 tasks in 18.24 seconds.
📈 Throughput: 822.4 tasks/min
```

---

## Repository Structure

```
distributed-job-queue/
├── app.py                  # FastAPI server & SSE streaming router
├── worker.py               # Worker execution loop with rate limiting & heartbeats
├── load_test.py            # Concurrent benchmark generator
├── test_queue.py           # Self-check test suite
├── requirements.txt        # Python dependencies
├── Dockerfile              # Container definition for API & workers
├── docker-compose.yml      # Orchestration for Redis, API, and workers
├── core/
│   ├── queue_engine.py     # Redis queue operations & backoff scheduler
│   └── tasks.py            # Workload execution routines
└── static/
    ├── index.html          # High-contrast operations dashboard
    └── style.css           # Dashboard layout & container styles
```

---

## License

MIT License - feel free to use and adapt in your own distributed systems.

