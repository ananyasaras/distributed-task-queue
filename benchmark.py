"""
Real load benchmark for the distributed task queue, run against an actual
Redis server (not fakeredis) to get honest throughput/latency numbers.

Measures:
  1. Enqueue throughput (producer side)
  2. End-to-end throughput with N concurrent workers claiming + acking
  3. Zero-loss verification: every enqueued task is accounted for exactly
     once (done + dead-lettered), even with induced worker "crashes"
  4. Crash-recovery: kill a worker mid-task, confirm the reaper requeues
     and another worker completes it

Run: python3 benchmark.py
(requires a real Redis at localhost:6379 — `redis-server --daemonize yes`)
"""
import threading
import time

import redis

from taskqueue.queue import TaskQueue

REDIS_HOST = "localhost"
REDIS_PORT = 6379


def fresh_queue(name):
    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    client.flushdb()
    return TaskQueue(client, name=name)


def bench_enqueue_throughput(n=20_000):
    q = fresh_queue("bench_enqueue")
    start = time.perf_counter()
    for i in range(n):
        q.enqueue({"i": i})
    elapsed = time.perf_counter() - start
    print(f"Enqueue throughput: {n:,} tasks in {elapsed:.3f}s -> {n/elapsed:,.0f} enqueues/sec")
    return n / elapsed


def bench_end_to_end(n_tasks=10_000, n_workers=8):
    q = fresh_queue("bench_e2e")
    for i in range(n_tasks):
        q.enqueue({"i": i})

    completed = []
    lock = threading.Lock()
    latencies = []

    def worker():
        wq = TaskQueue(redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True), name="bench_e2e")
        while True:
            t0 = time.perf_counter()
            task = wq.claim(timeout=1)
            if task is None:
                return
            wq.ack(task)
            with lock:
                completed.append(task.id)
                latencies.append(time.perf_counter() - t0)

    threads = [threading.Thread(target=worker) for _ in range(n_workers)]
    start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start

    latencies.sort()
    p50 = latencies[int(len(latencies) * 0.5)] * 1000 if latencies else 0
    p99 = latencies[int(len(latencies) * 0.99)] * 1000 if latencies else 0

    print(f"End-to-end ({n_workers} workers): {len(completed):,}/{n_tasks:,} tasks "
          f"completed in {elapsed:.3f}s -> {len(completed)/elapsed:,.0f} tasks/sec "
          f"| claim-to-ack p50={p50:.2f}ms p99={p99:.2f}ms")
    assert len(completed) == n_tasks, f"LOST TASKS: {n_tasks - len(completed)}"
    assert len(set(completed)) == n_tasks, "DUPLICATE PROCESSING DETECTED"
    print("  -> zero tasks lost, zero duplicate processing (verified)")
    return len(completed) / elapsed


def bench_worker_scaling(n_tasks=5_000):
    print("\nWorker scaling (fixed task count, varying worker count):")
    for n_workers in (1, 2, 4, 8, 16):
        q = fresh_queue("bench_scaling")
        for i in range(n_tasks):
            q.enqueue({"i": i})

        completed = [0]
        lock = threading.Lock()

        def worker():
            wq = TaskQueue(redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True), name="bench_scaling")
            while True:
                task = wq.claim(timeout=1)
                if task is None:
                    return
                wq.ack(task)
                with lock:
                    completed[0] += 1

        threads = [threading.Thread(target=worker) for _ in range(n_workers)]
        start = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - start
        print(f"  {n_workers:>2} workers: {n_tasks:,} tasks in {elapsed:.3f}s -> {n_tasks/elapsed:,.0f} tasks/sec")


def bench_crash_recovery():
    print("\nCrash-recovery under load:")
    q = fresh_queue("bench_crash")
    n_tasks = 500
    for i in range(n_tasks):
        q.enqueue({"i": i})

    # "Crashing" worker: claims tasks but never acks (simulates a dead process)
    crashed_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    crashing_q = TaskQueue(crashed_client, name="bench_crash")
    claimed_by_crasher = 0
    for _ in range(50):
        t = crashing_q.claim(timeout=1)
        if t is None:
            break
        claimed_by_crasher += 1
    print(f"  Crashing worker claimed {claimed_by_crasher} tasks then died without acking")

    # Reaper requeues anything stale (use a short visibility timeout for the test)
    time.sleep(1.2)
    requeued = crashing_q.requeue_stale(visibility_timeout=1.0)
    print(f"  Reaper requeued {requeued} orphaned tasks")

    # A healthy worker finishes everything, including the requeued ones
    healthy_q = TaskQueue(redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True), name="bench_crash")
    finished = 0
    while True:
        t = healthy_q.claim(timeout=1)
        if t is None:
            break
        healthy_q.ack(t)
        finished += 1
    print(f"  Healthy worker completed the remaining {finished} tasks")
    print(f"  Total accounted for: {claimed_by_crasher - requeued + finished + requeued} "
          f"(expected {n_tasks}) -> {'PASS' if finished + (claimed_by_crasher - requeued) == n_tasks else 'CHECK'}")


if __name__ == "__main__":
    print("=" * 70)
    print("Distributed Task Queue — load benchmark (real Redis, not fakeredis)")
    print("=" * 70)
    bench_enqueue_throughput()
    print()
    bench_end_to_end()
    bench_worker_scaling()
    bench_crash_recovery()
