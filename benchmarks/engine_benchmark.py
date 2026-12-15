"""Measure local durable dispatch and recovery with independent worker processes."""

import argparse
import json
import math
import platform
import subprocess
import sys
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from statistics import median, quantiles
from tempfile import TemporaryDirectory
from time import perf_counter, sleep

from execution_engine import TaskQueue, TaskSpec


def simulated_io(milliseconds, parents):
    if milliseconds:
        sleep(milliseconds / 1000)
    return milliseconds


def checkpoint(request, parents):
    return {"plan": f"draft an answer about {request}"}


def interrupted_step(marker, parents):
    try:
        Path(marker).touch(exist_ok=False)
    except FileExistsError:
        return {"draft": parents["plan"]["plan"]}
    # This process is deliberately killed after it creates the marker.
    while True:
        sleep(0.05)


def finalize(value, parents):
    return parents["draft"]["draft"].upper()


HANDLERS = {
    "simulated_io": simulated_io,
    "checkpoint": checkpoint,
    "interrupted_step": interrupted_step,
    "finalize": finalize,
}


@contextmanager
def workers(path, names, *, lease=5):
    processes = []
    try:
        for name in names:
            processes.append(subprocess.Popen([
                sys.executable, "-m", "execution_engine.worker", str(path),
                "benchmarks.engine_benchmark", "--worker-id", name,
                "--lease-seconds", str(lease), "--poll-seconds", "0.005",
            ]))
        yield processes
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
        for process in processes:
            process.wait(timeout=10)


def wait_until(predicate, *, timeout=30):
    deadline = perf_counter() + timeout
    while perf_counter() < deadline:
        result = predicate()
        if result:
            return result
        sleep(0.005)
    raise TimeoutError("Benchmark did not reach its expected state")


def finished(queue, workflow):
    state = queue.snapshot(workflow)
    if any(task["state"] in ("dead", "blocked") for task in state.values()):
        raise RuntimeError(f"Benchmark tasks failed: {state}")
    return state if state and all(task["state"] == "done" for task in state.values()) else None


def throughput(path, *, worker_count, seconds, task_ms):
    def batch(queue, count):
        workflow = queue.submit(
            TaskSpec(str(index), "simulated_io", task_ms) for index in range(count)
        )
        wait_until(lambda: finished(queue, workflow))
        return workflow

    with TaskQueue(path) as queue, workers(path, (f"worker-{i + 1}" for i in range(worker_count))):
        batch(queue, worker_count * 8)
        batches = []
        start = perf_counter()
        while perf_counter() - start < seconds:
            batches.append(batch(queue, worker_count * 4))
        elapsed = perf_counter() - start

    assignments = Counter()
    latencies = []
    with TaskQueue(path) as queue:
        for workflow in batches:
            submitted = {}
            for event in queue.traces(workflow):
                if event["event"] == "submitted":
                    submitted[event["key"]] = event["at"]
                elif event["event"] == "dispatched":
                    latencies.append((event["at"] - submitted[event["key"]]) * 1000)
                elif event["event"] == "completed":
                    assignments[event["worker"]] += 1
    total = len(batches) * worker_count * 4
    if sum(assignments.values()) != total or len(latencies) != total:
        raise RuntimeError("Throughput run contains missing or repeated tasks")
    return {
        "elapsed_seconds": elapsed,
        "completed": total,
        "tasks_per_second": total / elapsed,
        "p95_dispatch_ms": quantiles(latencies, n=100, method="inclusive")[94],
        "completed_by_worker": dict(sorted(assignments.items())),
    }


def crash_recovery(path, *, lease):
    marker = path.with_suffix(".started")
    with TaskQueue(path) as queue, workers(path, ["killed"], lease=lease) as (original,):
        workflow = queue.submit([
            TaskSpec("plan", "checkpoint", "Python queues"),
            TaskSpec("draft", "interrupted_step", str(marker), depends_on=("plan",),
                     backoff_seconds=0.05),
            TaskSpec("final", "finalize", depends_on=("draft",)),
        ])
        wait_until(marker.exists)
        before = queue.snapshot(workflow)
        if before["plan"]["state"] != "done" or before["draft"]["state"] != "running":
            raise RuntimeError("The crash was not injected after a committed checkpoint")
        start = perf_counter()
        original.kill()
        if original.wait(timeout=10) == 0:
            raise RuntimeError("The original worker did not exit abnormally")

    with TaskQueue(path) as queue, workers(path, ["replacement"], lease=lease):
        after = wait_until(lambda: finished(queue, workflow))
        recovery = perf_counter() - start
        events = queue.traces(workflow)
    commits = Counter(event["key"] for event in events if event["event"] == "completed")
    if (after["plan"]["attempt"] != 1 or after["draft"]["attempt"] != 2
            or after["draft"]["worker"] != "replacement"
            or after["final"]["result"] != "DRAFT AN ANSWER ABOUT PYTHON QUEUES"
            or commits != {"plan": 1, "draft": 1, "final": 1}):
        raise RuntimeError(f"Unexpected checkpoints after the crash: {after}")
    return {
        "seconds_to_workflow_complete": recovery,
        "submitted": len(before),
        "completed": sum(task["state"] == "done" for task in after.values()),
        "completed_once": len(commits),
        "retried_from_checkpoint": 1,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--seconds", type=float, default=10, help="Minimum duration per throughput trial")
    parser.add_argument("--task-ms", type=float, default=10)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--crashes", type=int, default=5)
    parser.add_argument("--lease-seconds", type=float, default=1.5)
    args = parser.parse_args()
    durations = (args.seconds, args.task_ms, args.lease_seconds)
    if (not all(map(math.isfinite, durations))
            or min(args.workers, args.seconds, args.trials, args.crashes, args.lease_seconds) <= 0
            or args.task_ms < 0):
        parser.error("Use positive settings and a nonnegative task duration")
    with TemporaryDirectory(prefix="dtq-benchmark-") as temporary:
        folder = Path(temporary)
        runs = [
            throughput(folder / f"throughput-{index}.db", worker_count=args.workers,
                       seconds=args.seconds, task_ms=args.task_ms)
            for index in range(args.trials)
        ]
        crashes = [crash_recovery(folder / f"crash-{index}.db", lease=args.lease_seconds)
                   for index in range(args.crashes)]
    print(json.dumps({
        "platform": platform.platform(),
        "python": platform.python_version(),
        "worker_processes": args.workers,
        "simulated_io_ms": args.task_ms,
        "median_tasks_per_second": median(run["tasks_per_second"] for run in runs),
        "median_p95_dispatch_ms": median(run["p95_dispatch_ms"] for run in runs),
        "throughput_trials": runs,
        "crash_lease_seconds": args.lease_seconds,
        "median_recovery_seconds": median(run["seconds_to_workflow_complete"] for run in crashes),
        "crash_recovery_trials": crashes,
        "lost_tasks": sum(run["submitted"] - run["completed"] for run in crashes),
    }, indent=2))


if __name__ == "__main__":
    main()
