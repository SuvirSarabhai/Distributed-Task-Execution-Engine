# Durable engine benchmarks

These measurements were taken on the local Windows PC with an Intel Core i7-10610U,
Python 3.11.9, and SQLite in WAL mode. The four worker processes all completed tasks
in every throughput trial. The benchmark uses synthetic handlers and makes no model API calls.

| Workload | Trials | Completed tasks | Median tasks/sec | Median p95 dispatch |
| --- | ---: | ---: | ---: | ---: |
| Simulated 10 ms I/O | 3 | 2,432 | 77.5 | 194.4 ms |
| No-op | 3 | 6,544 | 223.6 | 64.8 ms |

Each trial warms up the workers, then submits batches of 16 for at least 10 seconds.
Throughput includes durable submission, execution, and completion. Dispatch latency
runs from the submission timestamp to the timestamp of the worker's claim.

## Crash recovery

Across 10 trials, the benchmark killed the only worker process while it was executing
the middle step of a three-step workflow. It then started a replacement against the
same database. Each trial used a 1.5-second heartbeat lease and a 50 ms retry delay.
The median time from issuing the process kill to observing the completed workflow was
**1.58 seconds**, with a range of **1.57–1.62 seconds**.

All **30 of 30 tasks** committed a completion, with **zero lost tasks**. In every trial,
the first step's checkpoint was reused without rerunning it, and the interrupted step
committed on its second attempt.

## Reproduce

Run these commands from the repository root with the project installed:

```powershell
python -m benchmarks.engine_benchmark
python -m benchmarks.engine_benchmark --task-ms 0
python -m pytest -q
```

Each benchmark command reports individual trial results as JSON and runs five process
crash trials. The runner creates and cleans up temporary databases and worker processes.
