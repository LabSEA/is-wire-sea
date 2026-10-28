"""Measure binary image copies and callback scheduling without broker overhead.

The reusable worker is an isolated experiment, not the StreamSubscription API.
Run with PYTHONPATH pointing to an old checkout to compare implementations.
"""

import argparse
import json
import platform
import statistics
import threading
import time
from importlib.metadata import version
from queue import Queue

from is_wire.core import Message


def measure(function, iterations):
    samples = []
    for _ in range(iterations):
        begin = time.perf_counter_ns()
        function()
        samples.append((time.perf_counter_ns() - begin) / 1e6)
    return {"median_ms": statistics.median(samples), "mean_ms": statistics.fmean(samples),
            "p95_ms": sorted(samples)[int((len(samples) - 1) * 0.95)]}


def callback_scheduling(iterations):
    def fresh_thread():
        completed = threading.Event()
        thread = threading.Thread(target=completed.set, daemon=True)
        thread.start()
        completed.wait()
        thread.join()
    fresh = measure(fresh_thread, iterations)
    work = Queue(maxsize=1)
    def worker():
        while True:
            completed = work.get()
            if completed is None:
                return
            completed.set()
    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    def reused_thread():
        completed = threading.Event()
        work.put(completed)
        completed.wait()
    try:
        reused = measure(reused_thread, iterations)
    finally:
        work.put(None)
        thread.join()
    return {"fresh_thread": fresh, "reusable_worker_experiment": reused}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100)
    arguments = parser.parse_args()
    if arguments.iterations < 2:
        parser.error("iterations must be at least two")
    try:
        from is_msgs.image_pb2 import Image
    except ImportError as error:
        raise RuntimeError("This benchmark needs the optional is-msgs-sea package") from error
    result = {"python": platform.python_version(), "protobuf": version("protobuf"),
              "iterations": arguments.iterations, "images": {}}
    for size in (100 * 1024, 1024 * 1024, 10 * 1024 * 1024):
        image = Image(data=b"x" * size)
        message = Message(image)
        result["images"][str(size)] = {
            "pack": measure(lambda image=image: Message(image), arguments.iterations),
            "unpack": measure(lambda message=message: message.unpack(Image), arguments.iterations),
        }
    result["callback_scheduling"] = callback_scheduling(arguments.iterations)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
