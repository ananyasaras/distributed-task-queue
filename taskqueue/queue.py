"""
A distributed task queue built on Redis's "reliable queue" pattern
(BRPOPLPUSH / LMOVE), with:

  - at-least-once delivery: a task only leaves the "processing" list once
    a worker explicitly acks it
  - automatic retries with a per-task max-retry count
  - a dead-letter queue for tasks that exhaust their retries
  - a reaper that requeues tasks claimed by a worker that crashed or
    stalled past a visibility timeout, so no task is silently lost

This is intentionally dependency-light (just `redis`) so the mechanics are
visible rather than hidden behind a framework like Celery.
"""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

import redis


@dataclass
class Task:
    id: str
    payload: Dict[str, Any]
    retries: int = 0
    max_retries: int = 3
    created_at: float = field(default_factory=time.time)

    def to_json(self) -> str:
        return json.dumps({
            "id": self.id,
            "payload": self.payload,
            "retries": self.retries,
            "max_retries": self.max_retries,
            "created_at": self.created_at,
        })

    @staticmethod
    def from_json(raw: str) -> "Task":
        data = json.loads(raw)
        return Task(**data)


class TaskQueue:
    """A named queue. Multiple `TaskQueue` instances pointed at the same
    Redis + name form a distributed queue: any number of producer and
    worker processes can share it safely.
    """

    def __init__(self, redis_client: redis.Redis, name: str = "tasks"):
        self.redis = redis_client
        self.name = name
        self.queue_key = f"{name}:queue"
        self.processing_key = f"{name}:processing"
        self.claims_key = f"{name}:processing:claims"   # zset: task_id -> claim_time
        self.dead_letter_key = f"{name}:dead"

    # ------------------------------------------------------------------
    # Producer side
    # ------------------------------------------------------------------
    def enqueue(self, payload: Dict[str, Any], max_retries: int = 3) -> str:
        """Add a new task to the queue. Returns the task id."""
        task = Task(id=str(uuid.uuid4()), payload=payload, max_retries=max_retries)
        self.redis.lpush(self.queue_key, task.to_json())
        return task.id

    # ------------------------------------------------------------------
    # Worker side
    # ------------------------------------------------------------------
    def claim(self, timeout: int = 5) -> Optional[Task]:
        """Atomically move one task from the main queue to the
        in-flight/processing list and return it. Blocks up to `timeout`
        seconds waiting for work; returns None if nothing showed up.
        """
        raw = self.redis.brpoplpush(self.queue_key, self.processing_key, timeout=timeout)
        if raw is None:
            return None
        task = Task.from_json(raw)
        self.redis.zadd(self.claims_key, {raw: time.time()})
        return task

    def ack(self, task: Task) -> None:
        """Mark a task as successfully completed: remove it from the
        in-flight list so it's gone for good.
        """
        raw = task.to_json()
        self.redis.lrem(self.processing_key, 1, raw)
        self.redis.zrem(self.claims_key, raw)

    def fail(self, task: Task) -> None:
        """Mark a task as failed. Re-enqueues it if retries remain,
        otherwise moves it to the dead-letter queue.
        """
        raw = task.to_json()
        self.redis.lrem(self.processing_key, 1, raw)
        self.redis.zrem(self.claims_key, raw)

        task.retries += 1
        if task.retries <= task.max_retries:
            self.redis.lpush(self.queue_key, task.to_json())
        else:
            self.redis.lpush(self.dead_letter_key, task.to_json())

    # ------------------------------------------------------------------
    # Crash recovery
    # ------------------------------------------------------------------
    def requeue_stale(self, visibility_timeout: float = 30.0) -> int:
        """Find tasks that have been claimed longer than
        `visibility_timeout` seconds without being acked or failed
        (i.e. the worker that claimed them likely crashed) and put them
        back on the main queue. Returns the number requeued.

        Call this periodically from a supervisor/reaper process — it's
        what makes the queue resilient to worker crashes rather than just
        worker-reported failures.
        """
        cutoff = time.time() - visibility_timeout
        stale = self.redis.zrangebyscore(self.claims_key, "-inf", cutoff)
        requeued = 0
        for raw in stale:
            # Only requeue if it's still actually in the processing list
            # (avoids a race where it was acked between the zrange and here).
            removed = self.redis.lrem(self.processing_key, 1, raw)
            self.redis.zrem(self.claims_key, raw)
            if removed:
                task = Task.from_json(raw)
                task.retries += 1
                if task.retries <= task.max_retries:
                    self.redis.lpush(self.queue_key, task.to_json())
                else:
                    self.redis.lpush(self.dead_letter_key, task.to_json())
                requeued += 1
        return requeued

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------
    def queue_length(self) -> int:
        return self.redis.llen(self.queue_key)

    def processing_length(self) -> int:
        return self.redis.llen(self.processing_key)

    def dead_letter_length(self) -> int:
        return self.redis.llen(self.dead_letter_key)

    def dead_letter_tasks(self) -> list:
        return [Task.from_json(raw) for raw in self.redis.lrange(self.dead_letter_key, 0, -1)]
