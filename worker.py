"""
Example worker. Run several of these (separate processes/containers) to
see distributed processing in action — they all pull from the same Redis
queue, so work is automatically load-balanced across them.

Usage:
    python worker.py [worker_name]
"""
import os
import random
import sys
import time

import redis

from taskqueue import TaskQueue

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")


def process(task) -> None:
    """Simulated work. Raises to simulate a failure ~20% of the time so
    you can watch retries and the dead-letter queue in action.
    """
    print(f"[{WORKER_NAME}] processing task {task.id}: {task.payload}")
    time.sleep(random.uniform(0.2, 0.8))
    if random.random() < 0.2:
        raise RuntimeError("simulated transient failure")


if __name__ == "__main__":
    WORKER_NAME = sys.argv[1] if len(sys.argv) > 1 else f"worker-{random.randint(1000, 9999)}"
    client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    q = TaskQueue(client, name="demo")

    print(f"[{WORKER_NAME}] started, waiting for tasks...")
    while True:
        task = q.claim(timeout=5)
        if task is None:
            continue
        try:
            process(task)
            q.ack(task)
            print(f"[{WORKER_NAME}] completed {task.id}")
        except Exception as exc:
            q.fail(task)
            print(f"[{WORKER_NAME}] failed {task.id} ({exc}) — retry {task.retries}/{task.max_retries}")
