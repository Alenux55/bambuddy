"""Concurrency and lifecycle tests for the raw chamber-camera hub."""

import asyncio
from collections.abc import AsyncGenerator

import pytest

from backend.app.services.chamber_camera_hub import (
    ChamberCameraHub,
    ChamberCameraHubRegistry,
    NativeChamberFrame,
)

pytestmark = pytest.mark.asyncio


def frame(number: int) -> NativeChamberFrame:
    jpeg = b"\xff\xd8" + bytes([number]) + b"\xff\xd9"
    return NativeChamberFrame(header=len(jpeg).to_bytes(4, "little") + bytes(12), jpeg=jpeg)


async def test_two_subscribers_share_one_upstream_source():
    state = {"connections": 0}

    async def source(stop: asyncio.Event) -> AsyncGenerator[NativeChamberFrame, None]:
        state["connections"] += 1
        yield frame(1)
        await stop.wait()

    hub = ChamberCameraHub(7, source, idle_grace_seconds=0)
    first, second = await asyncio.gather(hub.subscribe(), hub.subscribe())

    assert await asyncio.wait_for(first.get(), 1) == frame(1)
    assert await asyncio.wait_for(second.get(), 1) == frame(1)
    assert state["connections"] == 1
    await hub.stop()


async def test_slow_subscriber_drops_oldest_frame_without_blocking_healthy_one():
    release = asyncio.Event()
    consumed = [asyncio.Event() for _ in range(4)]

    async def source(stop: asyncio.Event) -> AsyncGenerator[NativeChamberFrame, None]:
        await release.wait()
        for number in range(1, 5):
            yield frame(number)
            await consumed[number - 1].wait()
        await stop.wait()

    hub = ChamberCameraHub(7, source, queue_size=2)
    slow = await hub.subscribe()
    healthy = await hub.subscribe()

    async def drain_healthy():
        received = []
        for index in range(4):
            received.append(await healthy.get())
            consumed[index].set()
        return received

    healthy_drain = asyncio.create_task(drain_healthy())
    release.set()

    healthy_frames = await asyncio.wait_for(healthy_drain, 1)
    assert healthy_frames == [frame(1), frame(2), frame(3), frame(4)]
    assert [slow.get_nowait(), slow.get_nowait()] == [frame(3), frame(4)]
    await hub.stop()


async def test_late_subscriber_is_primed_with_latest_frame():
    produced = asyncio.Event()

    async def source(stop: asyncio.Event) -> AsyncGenerator[NativeChamberFrame, None]:
        yield frame(9)
        produced.set()
        await stop.wait()

    hub = ChamberCameraHub(7, source)
    first = await hub.subscribe()
    await produced.wait()
    assert await first.get() == frame(9)

    late = await hub.subscribe()
    assert late.get_nowait() == frame(9)
    await hub.stop()


async def test_resubscribe_during_grace_reuses_running_source():
    state = {"connections": 0}

    async def source(stop: asyncio.Event) -> AsyncGenerator[NativeChamberFrame, None]:
        state["connections"] += 1
        while not stop.is_set():
            yield frame(1)
            await asyncio.sleep(0.01)

    hub = ChamberCameraHub(7, source, idle_grace_seconds=0.1)
    first = await hub.subscribe()
    await first.get()
    await hub.unsubscribe(first)
    await asyncio.sleep(0.02)
    second = await hub.subscribe()
    await second.get()

    assert state["connections"] == 1
    await hub.stop()


async def test_registry_concurrent_get_or_create_returns_one_hub():
    registry = ChamberCameraHubRegistry()

    async def source(stop: asyncio.Event) -> AsyncGenerator[NativeChamberFrame, None]:
        await stop.wait()
        return
        yield  # pragma: no cover

    hubs = await asyncio.gather(*(registry.get_or_create(7, source) for _ in range(20)))
    assert len({id(hub) for hub in hubs}) == 1
    await registry.stop_all()


async def test_replacement_waits_for_predecessor_teardown():
    registry = ChamberCameraHubRegistry()
    state = {"open": 0, "peak": 0}

    async def source(stop: asyncio.Event) -> AsyncGenerator[NativeChamberFrame, None]:
        state["open"] += 1
        state["peak"] = max(state["peak"], state["open"])
        try:
            yield frame(1)
            await stop.wait()
        finally:
            await asyncio.sleep(0.02)
            state["open"] -= 1

    old = await registry.get_or_create(7, source)
    old_queue = await old.subscribe()
    await old_queue.get()
    await registry.stop(7)

    replacement = await registry.get_or_create(7, source)
    replacement_queue = await replacement.subscribe()
    await asyncio.wait_for(replacement_queue.get(), 1)

    assert state["peak"] == 1
    await registry.stop_all()
