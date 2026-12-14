# Distributed Task Queue System

A high-performance, fault-tolerant distributed task queue engine built with **Python**, **FastAPI**, **Redis**, and **Docker**. Designed to process 500+ tasks/minute across horizontally scaled worker nodes with priority scheduling, exponential backoff retries, per-worker rate limiting, and real-time telemetry.

---

## Benchmarks

Reproducible end-to-end benchmarks across **4 worker processes**, **20 concurrent producer threads**, and **`max_retries=3` (`2^retries` = 2s, 4s, 8s exponential backoff)** on local Redis. Full raw outputs are archived in [`benchmarks/`](benchmarks/).

### Summary Results (2 Runs per Profile, 60s+ Steady State)

| Profile | Run | Workload | Full Drain Wall | Terminal Throughput (`completed+failed`) | Completed-Only Rate | Worker Attempts Rate | Steady-State Window (`>=60s` active queue) | Latency (All Terminal) | Retries / Failed / Completed | Raw Log |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Mixed 3-type** (~21.7% fail) | Run 1 (`seed=101`) | 3,200 tasks (`1/3` email, `1/3` image, `1/3` flaky @ 50% `force_fail`) | 82.68s | **2,354.3 tasks/min** | 1,929.0 tasks/min | **3,710.6 attempts/min** | 66.7s: **2,627.0 tasks/min** (`4,163.2 att/min`) | p50: `34.83s`, p95: `66.74s` | `1,869` / `586` / `2,658` | [Run 1](benchmarks/2026-12-15-mixed-run1.txt) |
| **Mixed 3-type** (~21.7% fail) | Run 2 (`seed=102`) | 3,200 tasks (`1/3` email, `1/3` image, `1/3` flaky @ 50% `force_fail`) | 83.13s | **2,347.2 tasks/min** | 1,916.3 tasks/min | **3,695.5 attempts/min** | 63.8s: **2,688.1 tasks/min** (`4,282.2 att/min`) | p50: `35.12s`, p95: `67.54s` | `1,868` / `597` / `2,655` | [Run 2](benchmarks/2026-12-15-mixed-run2.txt) |
| **True 50% Failure Injection** | Run 1 (`seed=201`) | 2,600 tasks (50% non-failing, 50% `flaky_task` w/ `force_fail=True`) | 84.12s | **1,900.0 tasks/min** | 927.2 tasks/min | **4,688.8 attempts/min** | 74.9s: **1,951.4 tasks/min** (`4,852.5 att/min`) | p50: `39.61s`, p95: `76.24s` | `3,910` / `1,364` / `1,300` | [Run 1](benchmarks/2026-12-15-fail50-run1.txt) |
| **True 50% Failure Injection** | Run 2 (`seed=202`) | 2,600 tasks (50% non-failing, 50% `flaky_task` w/ `force_fail=True`) | 83.87s | **1,903.7 tasks/min** | 930.0 tasks/min | **4,701.6 attempts/min** | 76.8s: **1,920.3 tasks/min** (`4,779.9 att/min`) | p50: `38.30s`, p95: `75.42s` | `3,911` / `1,361` / `1,300` | [Run 2](benchmarks/2026-12-15-fail50-run2.txt) |

> **Why `fail50` terminal rate (`~1,902/min`) is lower than worker attempts (`~4,695/min`):** Under `force_fail=True` with `max_retries=3`, every failing task consumes **4 attempts** (initial + 3 backoff retries over `14s`) before ending `FAILED`, multiplying worker work per unique task by `2.5x`. Conversely, failing immediately (`0ms` sleep vs `50–100ms` success sleep) raises `attempts/min` compared to the `mixed` profile.

### Benchmark Environment & Reproduce Commands

| Parameter | Value |
| :--- | :--- |
| **Machine** | Apple M3, 8 GB RAM, macOS 26.4.1 |
| **Runtime** | Python 3.11.14, FastAPI + Uvicorn (1 process) |
| **Broker / Store** | Redis 8.10.0 (`local`, `localhost:6379`) |
| **Workers** | 4 local `worker.py` processes (`worker-1`..`worker-4`, `RateLimiter(max_rate_per_sec=15)`) |
| **Failure-Injection Method** | `mixed`: `force_fail=True` on 50% of `flaky_task` + 30% built-in random failures; `fail50`: deterministic 50% `force_fail=True` on `flaky_task` + 50% `send_email`/`process_image` |

To reproduce locally (with Redis running on `localhost:6379` and 4 `worker.py` + `uvicorn app:app --port 8000`):
```bash
# Mixed 3-type steady-state drain
python load_test.py --profile mixed --total 3200 --concurrency 20 --seed 101 --wait-drain

# True 50% failure-injection steady-state drain
python load_test.py --profile fail50 --total 2600 --concurrency 20 --seed 201 --wait-drain
```

### Observed Implementation Caveats (Measured As-Is on `main`)
1. **Duplicate delayed-task execution (~1.4%–2.5%):** [`core/queue_engine.py`](core/queue_engine.py) `process_delayed_tasks()` calls `zrangebyscore("queue:delayed", ...)` followed by a separate `zrem` per task. Across 4 polling workers, two workers occasionally promote the same delayed retry concurrently (e.g., `1,300 completed + 1,364 failed = 2,664` terminal events from `2,600` enqueued tasks in `fail50` Run 1).
2. **`RateLimiter` token-refill drift:** [`worker.py`](worker.py) `RateLimiter.acquire()` records `self.last_refill` before `time.sleep()` rather than after waking, allowing saturated workers to run slightly above the nominal `15 iter/sec` (`3,600 attempts/min`) cap (`4,163–4,852 attempts/min` in steady state).

---

## Key Features

- **Priority Queue Scheduling**: Uses Redis Sorted Sets (`ZSET`) to ensure high-priority tasks (e.g., P5) execute before lower-priority tasks.
- **Exponential Backoff Retry Logic**: Automatic retry scheduling (`2^retries` seconds delay) for transient failures, moving tasks to a delayed queue before re-enqueueing.
- **Per-Worker Rate Limiting**: Built-in token bucket algorithm preventing worker nodes from overwhelming downstream services or APIs.
- **Horizontal Container Scaling**: Docker Compose setup supporting multiple worker container replicas (`docker-compose up --scale worker=4`).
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
   git clone https://github.com/aryan-nirmal/distributed-job-queue-system.git
   cd distributed-job-queue-system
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

Included is a concurrent benchmark runner (`load_test.py`) supporting both producer-submission tests and end-to-end 4-worker drain measurements:

```bash
# Default submission-only check (250 tasks, 20 threads; measures HTTP POST /tasks enqueue rate)
python load_test.py

# End-to-end worker drain with steady-state rates & Redis p50/p95 latencies
python load_test.py --profile fail50 --total 2600 --concurrency 20 --wait-drain
```

> **Note on earlier `822.4 tasks/min` sample:** Earlier runs of the default `python load_test.py` (`250 tasks in 18.24s -> 822.4 tasks/min`) measured only `POST /tasks` submission latency without `--wait-drain`. See the [Benchmarks](#benchmarks) section above for full 4-worker drain throughput, failure/retry counts, and latency percentiles across 60s+ steady-state runs.

---

## Repository Structure

```
distributed-job-queue-system/
├── app.py                  # FastAPI server & SSE streaming router
├── worker.py               # Worker execution loop with rate limiting & heartbeats
├── load_test.py            # Concurrent benchmark & drain generator
├── test_queue.py           # Self-check test suite
├── requirements.txt        # Python dependencies
├── Dockerfile              # Container definition for API & workers
├── docker-compose.yml      # Orchestration for Redis, API, and workers
├── benchmarks/             # Raw reproducible benchmark logs (2026-12-15)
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

