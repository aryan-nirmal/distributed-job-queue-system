import time
import requests
import random
import concurrent.futures

API_URL = "http://localhost:8000/tasks"

TASK_TYPES = ["send_email", "process_image", "flaky_task"]

def send_task(task_num):
    task_type = random.choice(TASK_TYPES)
    priority = random.randint(1, 5)
    payload = {
        "batch_id": "load_test_run",
        "item_num": task_num,
        "force_fail": (task_type == "flaky_task" and random.random() < 0.5)
    }
    
    try:
        resp = requests.post(API_URL, json={
            "task_type": task_type,
            "payload": payload,
            "priority": priority,
            "max_retries": 3
        }, timeout=2.0)
        return resp.status_code == 202
    except Exception as e:
        return False

def run_benchmark(total_tasks=250, concurrency=20):
    print(f"🚀 Starting Benchmark: Sending {total_tasks} tasks with concurrency={concurrency}...")
    start_time = time.time()
    
    successful = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(send_task, i) for i in range(total_tasks)]
        for f in concurrent.futures.as_completed(futures):
            if f.result():
                successful += 1
                
    elapsed = time.time() - start_time
    rate_per_min = (successful / elapsed) * 60.0
    
    print(f"✅ Finished! Sent {successful}/{total_tasks} tasks in {elapsed:.2f} seconds.")
    print(f"📈 Throughput: {rate_per_min:.1f} tasks/min")

if __name__ == "__main__":
    run_benchmark()
