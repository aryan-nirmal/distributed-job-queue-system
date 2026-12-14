import argparse
import concurrent.futures
import math
import random
import time
import redis
import requests
from requests.adapters import HTTPAdapter

API_URL = "http://localhost:8000/tasks"
TASK_TYPES = ["send_email", "process_image", "flaky_task"]


def _percentile(sorted_vals, pct):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f, c = math.floor(k), math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def _build_task_spec(task_num, profile="mixed", rng=None):
    r = rng or random
    if profile == "fail50":
        if task_num % 2 == 0:
            task_type = "send_email" if (task_num // 2) % 2 == 0 else "process_image"
            force_fail = False
        else:
            task_type = "flaky_task"
            force_fail = True
    else:
        task_type = r.choice(TASK_TYPES)
        force_fail = (task_type == "flaky_task" and r.random() < 0.5)

    return {
        "task_type": task_type,
        "payload": {
            "batch_id": f"load_test_{profile}",
            "item_num": task_num,
            "force_fail": force_fail,
        },
        "priority": r.randint(1, 5),
        "max_retries": 3,
    }


def send_task(task_num, profile="mixed", session=None, api_url=None, rng=None):
    client = session or requests
    url = api_url or API_URL
    body = _build_task_spec(task_num, profile=profile, rng=rng)
    try:
        resp = client.post(url, json=body, timeout=5.0)
        if resp.status_code == 202:
            return resp.json().get("task_id")
        return None
    except Exception:
        return None


def _collect_latencies(task_ids, redis_host, redis_port):
    r = redis.Redis(host=redis_host, port=redis_port, db=0, decode_responses=True)
    pipe = r.pipeline()
    for tid in task_ids:
        pipe.hmget(f"task:{tid}", "status", "created_at", "updated_at")
    rows = pipe.execute()
    all_lats = sorted(float(u) - float(cr) for _, cr, u in rows if cr and u)
    comp_lats = sorted(float(u) - float(cr) for st, cr, u in rows if st == "COMPLETED" and cr and u)
    return {
        "all_p50": _percentile(all_lats, 50),
        "all_p95": _percentile(all_lats, 95),
        "comp_p50": _percentile(comp_lats, 50),
        "comp_p95": _percentile(comp_lats, 95),
    }


def run_benchmark(
    total_tasks=250,
    concurrency=20,
    profile="mixed",
    wait_drain=False,
    api_url=None,
    redis_host="localhost",
    redis_port=6379,
    seed=None,
):
    target_url = api_url or API_URL
    stats_url = target_url.rsplit("/", 1)[0] + "/api/stats"
    rng = random.Random(seed) if seed is not None else random

    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=max(concurrency, 20), pool_maxsize=max(concurrency, 20))
    session.mount("http://", adapter)

    baseline_counters = {"enqueued": 0, "completed": 0, "failed": 0, "retried": 0}
    if wait_drain:
        baseline_counters = session.get(stats_url, timeout=5.0).json().get("counters", baseline_counters)

    print(
        f"Starting Benchmark: Sending {total_tasks} tasks "
        f"(profile={profile}, concurrency={concurrency}, wait_drain={wait_drain})..."
    )
    start_time = time.time()

    task_ids = []
    specs = [_build_task_spec(i, profile=profile, rng=rng) for i in range(total_tasks)]
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [
            executor.submit(lambda b: session.post(target_url, json=b, timeout=5.0), spec)
            for spec in specs
        ]
        for f in concurrent.futures.as_completed(futures):
            try:
                resp = f.result()
                if resp.status_code == 202:
                    task_ids.append(resp.json().get("task_id"))
            except Exception:
                pass

    successful = len(task_ids)
    enqueue_elapsed = time.time() - start_time
    enqueue_rate = (successful / enqueue_elapsed) * 60.0 if enqueue_elapsed > 0 else 0.0

    print(f"Finished Enqueue: {successful}/{total_tasks} tasks accepted in {enqueue_elapsed:.2f}s ({enqueue_rate:.1f} enqueue/min)")

    if not wait_drain:
        session.close()
        return

    samples = []
    while True:
        st = session.get(stats_url, timeout=5.0).json()
        c = st["counters"]
        dc = {k: c.get(k, 0) - baseline_counters.get(k, 0) for k in ("enqueued", "completed", "failed", "retried")}
        elapsed = time.time() - start_time
        samples.append((elapsed, st["queue_depth"], st["delayed_depth"], dc))
        if (
            st["queue_depth"] == 0
            and st["delayed_depth"] == 0
            and (dc["completed"] + dc["failed"]) >= successful
        ):
            break
        if elapsed > 300:
            print("TIMEOUT waiting for queue drain after 300s")
            break
        time.sleep(0.25)

    drain_elapsed = time.time() - start_time
    final_stats = session.get(stats_url, timeout=5.0).json()
    session.close()

    c = final_stats["counters"]
    dc = {k: c.get(k, 0) - baseline_counters.get(k, 0) for k in ("enqueued", "completed", "failed", "retried")}
    terminal = dc["completed"] + dc["failed"]
    attempts = terminal + dc["retried"]

    print(f"Full Drain Wall-Clock: {drain_elapsed:.2f}s | Workers Active: {len(final_stats.get('workers', {}))}")
    print(f"Counters Delta: enqueued={dc['enqueued']}, completed={dc['completed']}, failed={dc['failed']}, retried={dc['retried']}")
    print(f"Terminal Throughput (completed+failed): {(terminal / drain_elapsed) * 60.0:.1f} tasks/min")
    print(f"Completed-Only Throughput: {(dc['completed'] / drain_elapsed) * 60.0:.1f} tasks/min")
    print(f"Worker Attempts Throughput (completed+retried+failed): {(attempts / drain_elapsed) * 60.0:.1f} attempts/min")

    # Steady-state window: active primary queue with >=5s warmup elapsed
    active_samples = [s for s in samples if s[0] >= 5.0 and s[1] > 0]
    if len(active_samples) >= 2:
        t_a, _, _, ca = active_samples[0]
        t_b, _, _, cb = active_samples[-1]
        dt = t_b - t_a
        if dt >= 10.0:
            s_term = (cb["completed"] + cb["failed"]) - (ca["completed"] + ca["failed"])
            s_comp = cb["completed"] - ca["completed"]
            s_att = s_term + (cb["retried"] - ca["retried"])
            print(
                f"Steady-State Window ({t_a:.1f}s -> {t_b:.1f}s, {dt:.1f}s): "
                f"terminal={s_term / dt * 60.0:.1f} tasks/min | "
                f"completed={s_comp / dt * 60.0:.1f} tasks/min | "
                f"attempts={s_att / dt * 60.0:.1f} attempts/min"
            )

    lats = _collect_latencies([tid for tid in task_ids if tid], redis_host, redis_port)
    print(
        f"Latency (all terminal): p50={lats['all_p50']:.2f}s, p95={lats['all_p95']:.2f}s | "
        f"Latency (completed only): p50={lats['comp_p50']:.2f}s, p95={lats['comp_p95']:.2f}s"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Distributed Job Queue Benchmark Runner")
    parser.add_argument("--total", type=int, default=250)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--profile", choices=["mixed", "fail50"], default="mixed")
    parser.add_argument("--wait-drain", action="store_true")
    parser.add_argument("--api-url", default=API_URL)
    parser.add_argument("--redis-host", default="localhost")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    run_benchmark(
        total_tasks=args.total,
        concurrency=args.concurrency,
        profile=args.profile,
        wait_drain=args.wait_drain,
        api_url=args.api_url,
        redis_host=args.redis_host,
        redis_port=args.redis_port,
        seed=args.seed,
    )
