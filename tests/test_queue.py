import time

import fakeredis
import pytest

from taskqueue import TaskQueue


@pytest.fixture
def q():
    client = fakeredis.FakeRedis(decode_responses=True)
    return TaskQueue(client, name="test")


def test_enqueue_and_claim(q):
    task_id = q.enqueue({"job": "resize"})
    assert q.queue_length() == 1

    task = q.claim(timeout=1)
    assert task is not None
    assert task.id == task_id
    assert task.payload == {"job": "resize"}
    assert q.queue_length() == 0
    assert q.processing_length() == 1


def test_claim_returns_none_when_empty(q):
    assert q.claim(timeout=1) is None


def test_ack_removes_from_processing(q):
    q.enqueue({"job": "a"})
    task = q.claim(timeout=1)
    q.ack(task)
    assert q.processing_length() == 0


def test_fail_requeues_when_retries_remain(q):
    q.enqueue({"job": "a"}, max_retries=2)
    task = q.claim(timeout=1)
    q.fail(task)

    assert q.processing_length() == 0
    assert q.queue_length() == 1   # back on the main queue

    retried = q.claim(timeout=1)
    assert retried.retries == 1
    assert retried.id == task.id


def test_fail_moves_to_dead_letter_after_max_retries(q):
    q.enqueue({"job": "a"}, max_retries=1)

    # First attempt fails -> requeued (retries=1, at limit, still <= max)
    task = q.claim(timeout=1)
    q.fail(task)
    assert q.dead_letter_length() == 0
    assert q.queue_length() == 1

    # Second attempt fails -> exceeds max_retries -> dead letter
    task2 = q.claim(timeout=1)
    q.fail(task2)
    assert q.dead_letter_length() == 1
    assert q.queue_length() == 0

    dead = q.dead_letter_tasks()
    assert dead[0].id == task.id


def test_multiple_workers_dont_get_the_same_task(q):
    q.enqueue({"job": "only-one"})
    t1 = q.claim(timeout=1)
    t2 = q.claim(timeout=1)   # nothing left
    assert t1 is not None
    assert t2 is None


def test_fifo_ish_ordering_multiple_tasks(q):
    ids = [q.enqueue({"i": i}) for i in range(5)]
    claimed_ids = []
    for _ in range(5):
        t = q.claim(timeout=1)
        claimed_ids.append(t.id)
        q.ack(t)
    # LPUSH + BRPOPLPUSH gives FIFO order
    assert claimed_ids == ids


def test_requeue_stale_recovers_crashed_worker_tasks(q):
    q.enqueue({"job": "will-crash"})
    task = q.claim(timeout=1)   # worker "claims" it, then simulate a crash
                                  # (never acks or fails)
    assert q.processing_length() == 1

    # Not stale yet — nothing to requeue
    assert q.requeue_stale(visibility_timeout=10) == 0

    # Force the claim timestamp into the past to simulate elapsed time
    q.redis.zadd(q.claims_key, {task.to_json(): time.time() - 100}, xx=True)

    requeued = q.requeue_stale(visibility_timeout=10)
    assert requeued == 1
    assert q.processing_length() == 0
    assert q.queue_length() == 1

    recovered = q.claim(timeout=1)
    assert recovered.id == task.id
    assert recovered.retries == 1   # counted as a retry attempt


def test_requeue_stale_respects_max_retries(q):
    q.enqueue({"job": "flaky"}, max_retries=0)
    task = q.claim(timeout=1)
    q.redis.zadd(q.claims_key, {task.to_json(): time.time() - 100}, xx=True)

    q.requeue_stale(visibility_timeout=10)

    # max_retries=0 means a single failed attempt goes straight to dead-letter
    assert q.dead_letter_length() == 1
    assert q.queue_length() == 0


def test_independent_queues_dont_collide(q):
    other = TaskQueue(q.redis, name="other-queue")
    q.enqueue({"job": "a"})
    other.enqueue({"job": "b"})

    assert q.queue_length() == 1
    assert other.queue_length() == 1
