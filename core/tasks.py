import time
import random

# ponytail: simple dictionary mapping task names to execution handlers
def handle_send_email(payload: dict) -> str:
    recipient = payload.get("to", "user@example.com")
    time.sleep(0.05) # Simulate quick IO work
    return f"Email sent successfully to {recipient}"

def handle_process_image(payload: dict) -> str:
    image_url = payload.get("url", "image.jpg")
    time.sleep(0.1) # Simulate CPU intensive processing
    return f"Processed image {image_url}"

def handle_flaky_task(payload: dict) -> str:
    # Deliberately fails based on payload flag or random chance to test retries
    should_fail = payload.get("force_fail", False) or random.random() < 0.3
    if should_fail:
        raise ValueError("Simulated network timeout / API rate limit failure")
    time.sleep(0.05)
    return "Flaky task succeeded after retry"

TASK_HANDLERS = {
    "send_email": handle_send_email,
    "process_image": handle_process_image,
    "flaky_task": handle_flaky_task,
}

def execute_task(task_type: str, payload: dict) -> str:
    handler = TASK_HANDLERS.get(task_type, handle_send_email)
    return handler(payload)
