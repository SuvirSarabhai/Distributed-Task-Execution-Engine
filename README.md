# Distributed Task Queue (Python)

A **minimal distributed task queue system** implemented in Python, where a **Master process** distributes jobs to **Worker nodes** using **Sockets or REST**, with **retry logic**, **job status tracking**, and **concurrency support**.

This project is designed as an **educational and architectural reference** for distributed systems concepts rather than a production replacement for systems like Celery or Kafka.

---

## How to Run

```bash
# setup env
python -m venv .env

# activate env
.env\Scripts\active # Windows
# or
source .env/bin/activate

# run from project root
pip install -e .

# Run example
python examples/simple_task.py
```

---

## Durable workflow engine

The durable engine runs independent worker processes on a single host against a shared
local SQLite database. Submit a workflow as named tasks with optional dependencies,
priorities, and retry limits. Register each handler in a Python module as a callable
that accepts the task's input and a dictionary of completed parent results.

```python
# agent_tasks.py
def plan(request, parents):
    return {"steps": ["research", "draft"], "request": request}


def draft(request, parents):
    return {"draft_for": parents["plan"]["request"]}


HANDLERS = {"plan": plan, "draft": draft}
```

```python
from execution_engine import TaskQueue, TaskSpec

with TaskQueue("workflows.db") as queue:
    workflow = queue.submit([
        TaskSpec("plan", "plan", {"topic": "Python queues"}, priority=10),
        TaskSpec("draft", "draft", depends_on=("plan",)),
    ])
    print(workflow)
```

Run this command in each worker terminal. Independent steps can run concurrently
when multiple workers are available. You can call an LLM from any registered handler.

```powershell
python -m execution_engine.worker workflows.db agent_tasks
```

The queue prefers higher priorities among runnable tasks and breaks ties by submission
order. Failed attempts retry with exponential backoff. Exhausted tasks appear in
`queue.dead_letters()` and block their descendants. Use `queue.snapshot(workflow)`
for state and checkpoint results and `queue.traces(workflow)` for timestamped task events.
Use `queue.set_dispatch_rate(100)` to share a 100-dispatch-per-second limit across workers.

Workers renew leases during execution. After a worker exits, another worker can recover
an expired lease and retry that step. Finished steps keep their committed outputs across
process restarts. An interrupted handler may execute again, so use idempotency keys for
external side effects such as API writes.

See [the benchmark report](docs/engine-benchmarks.md) for local throughput, dispatch latency,
and process-crash recovery measurements.

---

## 📌 Features

- Master–Worker architecture
- Distributed job execution
- REST / Socket-based communication
- Job lifecycle tracking
- Retry logic with configurable limits
- Worker health monitoring (heartbeat-based)
- Concurrent task execution
- Fault-tolerant job reassignment
- Clean separation of concerns

---

## 🏗 Architecture Overview

```
+-------------+        REST / TCP        +-------------+
|             |  -------------------->  |             |
|   Master    |  <--------------------  |   Worker    |
|             |     Status Updates       |   Node      |
+-------------+                          +-------------+
       |
       |  Job State Tracking
       v
+------------------+
| Job Repository   |
| (In-Memory / DB) |
+------------------+
```

---

## 🧠 Core Concepts

### Master Process

Responsible for:

- Accepting job submissions
- Scheduling and dispatching jobs
- Tracking job states
- Retrying failed jobs
- Monitoring worker health

### Worker Nodes

Responsible for:

- Registering with the Master
- Fetching tasks
- Executing jobs concurrently
- Reporting results and failures
- Sending periodic heartbeats

---

## 🔄 Job Lifecycle

Each job transitions through well-defined states:

```
SUBMITTED
   ↓
QUEUED
   ↓
ASSIGNED
   ↓
RUNNING
   ↓
COMPLETED
   ↓
FAILED ──→ RETRY_QUEUED (if retries remain)
   ↓
DEAD_LETTER (max retries exceeded)
```

---

## 🔁 Retry Logic

- Jobs are retried on:

  - Worker failure
  - Task execution failure
  - Worker heartbeat timeout

- Retry attempts are capped
- Backoff strategy can be configured
- Failed jobs beyond retry limit are moved to a **dead-letter queue**

---

## ⚙ Concurrency Model

### Master

- Handles multiple workers concurrently
- Thread-safe job state transitions
- Supports async or multi-threaded execution

### Worker

- Executes multiple tasks in parallel
- Uses thread or process pools
- Task failures are isolated

---

## 📡 Communication

Supported communication styles:

- **REST (HTTP + JSON)**
- **Raw TCP sockets**

Typical interactions:

- Job submission
- Task assignment
- Result reporting
- Heartbeat monitoring

---

## 🧪 Fault Tolerance

- Worker crash detection via heartbeat timeout
- Automatic reassignment of in-progress jobs
- Network failure recovery
- Idempotent job handling (at-least-once delivery)

---

## 📊 Observability

- Job state transitions
- Worker registration / removal
- Failure and retry metrics
- Execution logs for debugging

---

## 🔐 Security Considerations

- Token-based authentication (optional)
- TLS support for communication
- Job payload validation
- Worker identity verification

---

## 🚀 Scalability

- Horizontally scalable worker nodes
- Stateless workers
- Pluggable job storage backend
- Supports high-throughput task dispatch

---

## 🎯 Use Cases

- Background job processing
- Distributed batch computation
- Microservice task orchestration
- Learning distributed systems internals
- Interview / system design demonstrations

---

## 📦 Project Status

**Development Status:** Alpha
This project is intended for:

- Learning
- Prototyping
- Architectural reference

Not recommended for production use without additional hardening.

---

## 🛠 Future Enhancements

- Job priorities
- Delayed / scheduled jobs
- DAG-based workflows
- Exactly-once semantics
- Persistent storage backend
- Web-based monitoring dashboard

---

## 📜 License

This project is licensed under the **GNU General Public License v3.0 or later (GPL-3.0-or-later)**.

See the `LICENSE` file for details.

---

## 👤 Author

**Developer Jarvis** (Pen Name)
GitHub: [https://github.com/DeveloperJarvis](https://github.com/DeveloperJarvis)

---

## 💡 Notes

This project intentionally avoids heavy dependencies to expose the **core mechanics of distributed task execution** clearly and transparently.
