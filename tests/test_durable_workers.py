import subprocess
import sys
from time import monotonic, sleep

import pytest

from execution_engine import TaskQueue, TaskSpec


@pytest.fixture
def worker(tmp_path):
    processes = []

    def start(worker_id, *, lease_seconds=2):
        process = subprocess.Popen([
            sys.executable, "-m", "execution_engine.worker", str(tmp_path / "queue.db"),
            "tests.engine_handlers", "--worker-id", worker_id, "--lease-seconds", str(lease_seconds),
        ])
        processes.append(process)
        return process

    yield start
    for process in processes:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)


def wait_until(predicate, *, timeout=15):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(0.02)
    pytest.fail("Condition did not occur before the worker timeout")


def test_workers_execute_independent_branches_concurrently_and_join(tmp_path, worker):
    ready_left = str(tmp_path / "left")
    ready_right = str(tmp_path / "right")
    with TaskQueue(tmp_path / "queue.db") as queue:
        workflow = queue.submit([
            TaskSpec("left", "rendezvous", {"ready": ready_left, "peer": ready_right, "name": "L"}),
            TaskSpec("right", "rendezvous", {"ready": ready_right, "peer": ready_left, "name": "R"}),
            TaskSpec("join", "collect", depends_on=("left", "right")),
        ])
        worker("one")
        worker("two")
        wait_until(lambda: queue.snapshot(workflow)["join"]["state"] == "done")
        state = queue.snapshot(workflow)
        assert state["left"]["worker"] != state["right"]["worker"]
        assert state["join"]["result"] == ["L", "R"]


def test_killed_worker_process_retries_from_a_committed_checkpoint(tmp_path, worker):
    marker = tmp_path / "first-attempt"
    path = tmp_path / "queue.db"
    with TaskQueue(path) as queue:
        workflow = queue.submit([
            TaskSpec("checkpoint", "echo", "preserved"),
            TaskSpec("interrupted", "resume", str(marker), depends_on=("checkpoint",),
                     backoff_seconds=0.05),
            TaskSpec("final", "collect", depends_on=("interrupted",)),
        ])
        first = worker("crash")
        wait_until(marker.exists)
        assert queue.snapshot(workflow)["checkpoint"]["state"] == "done"
        assert queue.snapshot(workflow)["interrupted"]["state"] == "running"
        first.kill()
        assert first.wait(timeout=10) != 0

    with TaskQueue(path) as queue:
        worker("replacement")
        wait_until(lambda: queue.snapshot(workflow)["final"]["state"] == "done")
        state = queue.snapshot(workflow)
        assert all(task["state"] == "done" for task in state.values())
        assert state["checkpoint"]["attempt"] == 1
        assert state["interrupted"]["attempt"] == 2
        assert state["interrupted"]["worker"] == "replacement"
        assert state["final"]["result"] == [{"resumed_from": "preserved"}]
        expired = [event for event in queue.traces(workflow) if event["event"] == "lease_expired"]
        assert [(event["key"], event["worker"]) for event in expired] == [("interrupted", "crash")]


def test_worker_errors_reach_dead_letter_without_stopping_the_process(tmp_path, worker):
    with TaskQueue(tmp_path / "queue.db") as queue:
        workflow = queue.submit([
            TaskSpec("bad", "unregistered", max_attempts=1),
            TaskSpec("good", "echo", 17),
        ])
        process = worker("one")
        wait_until(lambda: queue.snapshot(workflow)["good"]["state"] == "done")
        assert queue.snapshot(workflow)["good"]["result"] == 17
        assert "KeyError" in queue.dead_letters()[0]["error"]
        assert process.poll() is None
