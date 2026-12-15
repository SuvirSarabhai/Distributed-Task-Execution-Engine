"""Run an independent worker process against the shared task queue."""

import argparse
import importlib
import logging
import math
import sqlite3
import traceback
from pathlib import Path
from threading import Event, Lock, Thread
from uuid import uuid4

from execution_engine.queue import TaskQueue


def run_worker(path, handlers, *, worker_id=None, lease_seconds=5, poll_seconds=0.02, stop=None):
    """Run named handlers until stopped, renewing the current lease while they execute."""
    if not all(math.isfinite(value) and value > 0 for value in (lease_seconds, poll_seconds)):
        raise ValueError("Lease and polling intervals must be positive and finite")
    worker_id = worker_id or uuid4().hex
    stop = stop if stop is not None else Event()
    heartbeat_stop = Event()
    lock = Lock()
    active = None

    def keepalive():
        with TaskQueue(path) as heartbeats:
            while not heartbeat_stop.wait(lease_seconds / 3):
                with lock:
                    claim = active
                if claim is not None:
                    try:
                        heartbeats.heartbeat(claim, lease_seconds)
                    except sqlite3.OperationalError:
                        logging.exception("Could not renew lease for task %s", claim.task_id)

    with TaskQueue(path) as queue:
        heartbeat = Thread(target=keepalive, name="lease-heartbeat")
        heartbeat.start()
        try:
            while not stop.is_set():
                claim = queue.claim(worker_id, lease_seconds)
                if claim is None:
                    stop.wait(poll_seconds)
                    continue
                with lock:
                    active = claim
                try:
                    result = handlers[claim.handler](claim.input, claim.dependencies)
                    queue.complete(claim, result)
                except Exception:
                    queue.fail(claim, traceback.format_exc())
                finally:
                    with lock:
                        active = None
        finally:
            heartbeat_stop.set()
            heartbeat.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path, help="Path to the shared local SQLite database")
    parser.add_argument("handlers", help="Importable module exposing a HANDLERS mapping")
    parser.add_argument("--worker-id")
    parser.add_argument("--lease-seconds", type=float, default=5)
    parser.add_argument("--poll-seconds", type=float, default=0.02)
    args = parser.parse_args()
    handlers = importlib.import_module(args.handlers).HANDLERS
    try:
        run_worker(args.database, handlers, worker_id=args.worker_id,
                   lease_seconds=args.lease_seconds, poll_seconds=args.poll_seconds)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
