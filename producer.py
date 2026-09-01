"""
Enqueues a batch of demo tasks.

Usage:
    python producer.py [count]
"""
import os
import sys

import redis

from taskqueue import TaskQueue

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")

if __name__ == "__main__":
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 20

    client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    q = TaskQueue(client, name="demo")

    for i in range(count):
        task_id = q.enqueue({"job": "resize_image", "index": i}, max_retries=3)
        print(f"enqueued {task_id}")

    print(f"\n{count} tasks enqueued. Queue length: {q.queue_length()}")
