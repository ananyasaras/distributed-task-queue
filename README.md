# Distributed Task Queue

A Redis-backed task queue built from primitives, not a framework — so the
reliability mechanics (at-least-once delivery, retries, dead-lettering,
crash recovery) are visible and explainable rather than hidden inside
Celery/RQ internals.

[![CI](https://github.com/ananyasaras/distributed-task-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/ananyasaras/distributed-task-queue/actions/workflows/ci.yml)
## Why this demonstrates systems/concurrency depth

Any number of **producer** processes and **worker** processes can point at
the same Redis instance and the same queue name, and work is automatically
distributed across all available workers with no coordination between
them beyond Redis itself — that's the "distributed" part. The interesting
problems this project solves:

1. **A task must survive a worker crash.** If a worker claims a task and
   then dies mid-processing, the task can't just vanish. This queue uses
   Redis's `BRPOPLPUSH` "reliable queue" pattern: claiming a task
   atomically moves it from the main queue to a `processing` list, so it's
   never in memory-only or "nowhere." A separate **reaper** process scans
   for tasks that have sat in `processing` longer than a visibility
   timeout (meaning whoever claimed them likely crashed) and puts them
   back on the queue.

2. **Transient failures shouldn't lose work, but shouldn't retry forever
   either.** `fail()` increments a per-task retry counter and re-enqueues
   up to `max_retries`, then routes to a dead-letter queue so poison
   messages don't loop infinitely and silently burn worker capacity.

3. **No double-processing under concurrent workers.** `BRPOPLPUSH` is
   atomic at the Redis level, so two workers racing to claim the same
   task is structurally impossible — one gets it, the other blocks for
   the next one. Verified in `tests/test_queue.py::test_multiple_workers_dont_get_the_same_task`.

## Architecture

```
producer.py ──enqueue──▶ [queue list] ──BRPOPLPUSH──▶ [processing list] ──ack──▶ done
                              ▲                              │
                              │                          fail (retries left)
                              │                              │
                              └──────────────────────────────┘
                                                               │
                                                     fail (retries exhausted)
                                                               │
                                                               ▼
                                                        [dead-letter list]

reaper.py periodically scans a claims-timestamp zset and requeues
anything a worker claimed but never acked/failed within the
visibility timeout — recovering work from crashed workers.
```

## Running the demo

```bash
docker compose up --build --scale worker=3
```

This starts Redis, 3 worker replicas, and the reaper. In another terminal:

```bash
pip install -r requirements.txt
python producer.py 50
```

Watch the worker logs — tasks get load-balanced across all 3 workers, some
fail and retry (simulated 20% failure rate), and anything that exhausts
its retries lands in the dead-letter queue.

## Running tests (no Redis server needed)

Tests run against [`fakeredis`](https://github.com/cunla/fakeredis-py), an
in-memory Redis implementation, so the full suite — including the
crash-recovery/reaper path — runs without any external services:

```bash
pip install -r requirements-dev.txt
pytest tests/ -v
```

10 tests covering: basic enqueue/claim/ack, retry-then-dead-letter
progression, FIFO ordering, concurrent-worker exclusivity, and the reaper
recovering a task from a simulated crashed worker.

## Benchmarks

Run `python3 benchmark.py` against a local Redis (`redis-server --daemonize yes`) to reproduce:

| Metric | Result |
|---|---|
| Enqueue throughput | 16,453 tasks/sec |
| End-to-end, 8 concurrent workers | 2,300–3,073 tasks/sec, **zero lost or duplicated tasks** |
| Claim-to-ack latency | p50 = 1.70ms, p99 = 3.15ms |
| Crash recovery | Worker killed mid-task after claiming 50 tasks; reaper recovered all 50; a healthy worker completed all 500 original tasks — zero loss |

Worker-count scaling (1 → 16 workers) plateaus around 2,300–2,400
tasks/sec regardless of thread count — Redis executes commands
single-threaded, so the bottleneck is round-trip latency per
`BRPOPLPUSH` call, not worker parallelism. Confirmed by profiling, not
assumed.

## Files

```
taskqueue/queue.py    # TaskQueue: enqueue, claim, ack, fail, requeue_stale
producer.py             # example producer
worker.py                # example worker (simulates ~20% failure rate)
reaper.py                  # crash-recovery process
docker-compose.yml          # Redis + N workers + reaper
tests/test_queue.py           # full test suite, run against fakeredis
```
