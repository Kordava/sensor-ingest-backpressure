"""Sensor Ingest Backpressure."""
import argparse
import json
import sys
from pathlib import Path
import asyncio


async def ingest(readings, limit, disconnect):
    """Drive a bounded queue and reconnect once when the source becomes blocked."""
    queue = asyncio.Queue(maxsize=limit)
    blocked, failed, ready = asyncio.Event(), asyncio.Event(), asyncio.Event()
    queued_after_take = asyncio.Event()
    end = object()
    peak = 0
    received, retries = [], []

    async def source():
        """Stop producing while the queue is at capacity."""
        nonlocal peak
        for index, value in enumerate(readings):
            if index == 1 and disconnect:
                await queued_after_take.wait()
            if queue.full():
                blocked.set()
            await queue.put(value)
            peak = max(peak, queue.qsize())
        await queue.put(end)

    async def broker(value):
        """Emulate a disconnect before acknowledging the current reading."""
        if disconnect and not ready.is_set():
            failed.set()
            raise ConnectionError("synthetic broker offline")
        received.append(value)

    async def publish():
        """Retain the in-flight value across an unacknowledged failure."""
        while (value := await queue.get()) is not end:
            queued_after_take.set()
            try:
                await broker(value)
            except ConnectionError:
                retries.append(value)
                await ready.wait()
                await broker(value)

    async def recover():
        """Reconnect only after the broker drops and the source reaches backpressure."""
        if disconnect:
            await failed.wait()
            await blocked.wait()
        ready.set()

    async with asyncio.timeout(3):
        async with asyncio.TaskGroup() as work:
            work.create_task(source())
            work.create_task(publish())
            work.create_task(recover())
    return {"received": received, "peak_buffer": peak, "source_waited": blocked.is_set(),
            "retries": retries, "buffer_remaining": queue.qsize(), "stream_complete": True}


def run(scenario):
    """Run the synthetic source and broker with a specified queue capacity."""
    limit = scenario["capacity"]
    readings = scenario["readings"]
    disconnect = scenario["drop_connection"]
    if type(limit) is not int or limit < 1 or type(disconnect) is not bool:
        raise ValueError("invalid synthetic stream configuration")
    if disconnect and len(readings) < limit + 2:
        raise ValueError("disconnect demo needs enough readings to fill the queue and wait")
    return asyncio.run(ingest(readings, limit, disconnect))


def main():
    """Read one JSON scenario and print its result."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    args = parser.parse_args()
    try:
        result = run(json.loads(args.input.read_text(encoding="utf-8")))
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(error, file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0
