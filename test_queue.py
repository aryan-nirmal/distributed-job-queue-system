import time
from worker import RateLimiter
from core.tasks import execute_task

def test_rate_limiter():
    limiter = RateLimiter(max_rate_per_sec=100)
    start = time.time()
    for _ in range(10):
        limiter.acquire()
    elapsed = time.time() - start
    assert elapsed < 0.5, "Rate limiter bucket failed"
    print("[PASS] test_rate_limiter")

def test_task_execution():
    res = execute_task("send_email", {"to": "test@example.com"})
    assert "test@example.com" in res, "Task handler failed"
    print("[PASS] test_task_execution")

def test_flaky_task_retry_logic():
    try:
        execute_task("flaky_task", {"force_fail": True})
        assert False, "Should have thrown ValueError"
    except ValueError as e:
        assert "Simulated network timeout" in str(e)
        print("[PASS] test_flaky_task_retry_logic")


if __name__ == "__main__":
    test_rate_limiter()
    test_task_execution()
    test_flaky_task_retry_logic()
    print("\n✅ All self-check assertions passed!")
