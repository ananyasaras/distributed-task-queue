"""
Run alongside your workers (e.g. as a small standalone process or a
scheduled job) to requeue tasks abandoned by crashed workers.

Usage:
    python reaper.py [visibility_timeout_seconds]
"""
import os
import sys
import time

import redis

from taskqueue import TaskQueue

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")

if __name__ == "__main__":
    visibility_timeout = float(sys.argv[1]) if len(sys.argv) > 1 else 30.0

    client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    q = TaskQueue(client, name="demo")

    print(f"Reaper running, visibility timeout = {visibility_timeout}s")
    while True:
        n = q.requeue_stale(visibility_timeout=visibility_timeout)
        if n:
            print(f"Requeued {n} stale task(s)")
        time.sleep(5)
