import pytest

from execution_engine import TaskQueue, TaskSpec


@pytest.fixture
def clock():
    class Clock:
        now = 100.0

        def __call__(self):
            return self.now

        def advance(self, seconds):
            self.now += seconds

    return Clock()


@pytest.fixture
def queue(tmp_path, clock):
    with TaskQueue(tmp_path / "queue.db", clock=clock) as connection:
        yield connection


def test_claim_prefers_priority_and_breaks_ties_by_submission_order(queue):
    workflow = queue.submit([
        TaskSpec("low", "low", priority=1),
        TaskSpec("high-first", "high-first", priority=99),
        TaskSpec("high-second", "high-second", priority=99),
    ])
    assert [queue.claim("worker", 5).handler for _ in range(3)] == [
        "high-first", "high-second", "low",
    ]
    assert all(task["state"] == "running" for task in queue.snapshot(workflow).values())


def test_high_priority_dependencies_do_not_block_ready_tasks(queue):
    workflow = queue.submit([
        TaskSpec("last", "join", depends_on=("left", "right"), priority=100),
        TaskSpec("left", "branch", 1),
        TaskSpec("right", "branch", 2),
    ])
    left = queue.claim("one", 5)
    right = queue.claim("two", 5)
    assert queue.claim("three", 5) is None
    queue.complete(right, 20)
    assert queue.claim("three", 5) is None
    queue.complete(left, 10)
    join = queue.claim("three", 5)
    assert join.dependencies == {"left": 10, "right": 20}
    queue.complete(join, sum(join.dependencies.values()))
    assert queue.snapshot(workflow)["last"]["result"] == 30


@pytest.mark.parametrize("tasks", [
    [],
    [TaskSpec("repeat", "handler"), TaskSpec("repeat", "handler")],
    [TaskSpec("unknown-parent", "handler", depends_on=("missing",))],
    [TaskSpec("a", "handler", depends_on=("b",)), TaskSpec("b", "handler", depends_on=("a",))],
    [TaskSpec("a", "handler"), TaskSpec("b", "handler", depends_on=("a", "a"))],
    [TaskSpec("a", "handler", max_attempts=0)],
    [TaskSpec("a", "handler", backoff_seconds=float("nan"))],
])
def test_invalid_graphs_and_retry_settings_are_rejected(queue, tasks):
    with pytest.raises(ValueError):
        queue.submit(tasks)
    assert queue.claim("worker", 5) is None


def test_invalid_input_rolls_back_the_entire_workflow(queue):
    with pytest.raises(TypeError):
        queue.submit([TaskSpec("valid", "handler"), TaskSpec("invalid", "handler", object())])
    assert queue.claim("worker", 5) is None


def test_backoff_doubles_before_exhausted_task_moves_to_dead_letters(queue, clock):
    workflow = queue.submit([TaskSpec("root", "fail", {"value": 1}, backoff_seconds=2)])
    for delay in (2, 4):
        assert queue.fail(queue.claim("worker", 20), "temporary error")
        clock.advance(delay - 0.5)
        assert queue.claim("worker", 20) is None
        clock.advance(0.5)
    queue.fail(queue.claim("worker", 20), "permanent error")
    assert queue.dead_letters() == [{
        "workflow": workflow, "key": "root", "handler": "fail", "input": {"value": 1},
        "attempt": 3, "error": "permanent error",
    }]
    assert queue.claim("worker", 20) is None


def test_dead_letter_blocks_transitive_dependents_but_keeps_independent_work(queue):
    workflow = queue.submit([
        TaskSpec("root", "fail", max_attempts=1),
        TaskSpec("child", "handler", depends_on=("root",)),
        TaskSpec("descendant", "handler", depends_on=("child",)),
        TaskSpec("independent", "handler"),
    ])
    queue.fail(queue.claim("worker", 5), "error")
    queue.complete(queue.claim("worker", 5), True)
    assert {key: item["state"] for key, item in queue.snapshot(workflow).items()} == {
        "root": "dead", "child": "blocked", "descendant": "blocked", "independent": "done",
    }


def test_heartbeat_extends_lease_and_stale_attempt_cannot_settle_task(queue, clock):
    workflow = queue.submit([TaskSpec("task", "handler", backoff_seconds=0)])
    original = queue.claim("first", 3)
    clock.advance(2)
    assert queue.heartbeat(original, 3)
    clock.advance(2)
    assert queue.claim("second", 3) is None
    clock.advance(1)
    assert not queue.complete(original, "late")
    replacement = queue.claim("second", 3)
    assert replacement.task_id == original.task_id
    assert not queue.fail(original, "late failure")
    assert not queue.heartbeat(original, 3)
    assert queue.complete(replacement, "committed")
    assert queue.snapshot(workflow)["task"]["result"] == "committed"
    assert [entry["event"] for entry in queue.traces(workflow)] == [
        "submitted", "dispatched", "lease_expired", "retry_scheduled", "dispatched", "completed",
    ]


def test_global_dispatch_limit_across_connections_and_can_be_disabled(tmp_path, clock):
    path = tmp_path / "rate.db"
    with TaskQueue(path, clock=clock) as first, TaskQueue(path, clock=clock) as second:
        first.set_dispatch_rate(2)
        first.submit(TaskSpec(str(index), "handler") for index in range(3))
        assert first.claim("one", 5)
        assert second.claim("two", 5) is None
        clock.advance(0.5)
        assert second.claim("two", 5)
        first.set_dispatch_rate(None)
        assert second.claim("two", 5)


def test_checkpoint_survives_all_connections_closing(tmp_path, clock):
    path = tmp_path / "checkpoint.db"
    with TaskQueue(path, clock=clock) as first:
        workflow = first.submit([TaskSpec("root", "handler"),
                                 TaskSpec("child", "handler", depends_on=("root",))])
        first.complete(first.claim("original", 5), {"tokens": [1, 2]})
    with TaskQueue(path, clock=clock) as second:
        child = second.claim("replacement", 5)
        assert child.dependencies == {"root": {"tokens": [1, 2]}}
        second.complete(child, "ok")
        assert second.snapshot(workflow)["root"]["attempt"] == 1
