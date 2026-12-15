from pathlib import Path
from time import sleep


def echo(value, parents):
    return value


def resume(value, parents):
    marker = Path(value)
    try:
        marker.touch(exist_ok=False)
    except FileExistsError:
        return {"resumed_from": parents["checkpoint"]}
    while True:
        sleep(0.05)


def rendezvous(value, parents):
    Path(value["ready"]).touch()
    for _ in range(400):
        if Path(value["peer"]).exists():
            return value["name"]
        sleep(0.02)
    raise RuntimeError("Both branches must execute concurrently")


def collect(value, parents):
    return sorted(parents.values())


HANDLERS = {"echo": echo, "resume": resume, "rendezvous": rendezvous, "collect": collect}
