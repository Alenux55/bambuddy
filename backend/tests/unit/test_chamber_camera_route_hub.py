"""Web MJPEG and snapshot adapters for the shared chamber-camera hub."""

from __future__ import annotations

import asyncio
import struct
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend.app.api.routes import camera
from backend.app.services.chamber_camera_hub import ChamberCameraHubRegistry, NativeChamberFrame

pytestmark = pytest.mark.asyncio

PRINTER_ID = 8801


def native_frame(payload: bytes) -> NativeChamberFrame:
    jpeg = b"\xff\xd8" + payload + b"\xff\xd9"
    return NativeChamberFrame(header=struct.pack("<I", len(jpeg)) + bytes(12), jpeg=jpeg)


class FakeHub:
    def __init__(self, frames: list[NativeChamberFrame]) -> None:
        self.queue: asyncio.Queue[NativeChamberFrame] = asyncio.Queue()
        for frame in frames:
            self.queue.put_nowait(frame)
        self.latest_frame = frames[-1] if frames else None
        self.subscriber_count = 1
        self.unsubscribe = AsyncMock(return_value=0)


@pytest.fixture(autouse=True)
def clean_frame_state():
    camera._last_frames.pop(PRINTER_ID, None)
    camera._last_frame_times.pop(PRINTER_ID, None)
    camera._stream_start_times.pop(PRINTER_ID, None)
    yield
    camera._last_frames.pop(PRINTER_ID, None)
    camera._last_frame_times.pop(PRINTER_ID, None)
    camera._stream_start_times.pop(PRINTER_ID, None)


async def test_mjpeg_adapter_wraps_jpeg_and_unsubscribes():
    frame = native_frame(b"web")
    hub = FakeHub([frame])
    disconnected = AsyncMock(return_value=True)
    camera._stream_start_times[PRINTER_ID] = 1.0

    chunks = [
        chunk
        async for chunk in camera._iter_chamber_hub_mjpeg(
            hub,
            hub.queue,
            printer_id=PRINTER_ID,
            fps=5,
            is_disconnected=disconnected,
        )
    ]

    assert chunks == [
        b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
        + str(len(frame.jpeg)).encode()
        + b"\r\n\r\n"
        + frame.jpeg
        + b"\r\n"
    ]
    hub.unsubscribe.assert_awaited_once_with(hub.queue)
    assert PRINTER_ID not in camera._last_frames
    assert PRINTER_ID not in camera._stream_start_times


async def test_buffer_helpers_read_the_raw_hub_latest_frame(monkeypatch):
    frame = native_frame(b"shared")
    hub = FakeHub([frame])
    registry = MagicMock()
    registry.get.return_value = hub
    monkeypatch.setattr(camera, "chamber_camera_hubs", registry)

    assert camera.is_stream_active(PRINTER_ID) is True
    assert camera.get_buffered_frame(PRINTER_ID) == frame.jpeg
    assert camera.try_get_active_buffered_frame(PRINTER_ID) == frame.jpeg
    assert camera.live_frame_for_capture(PRINTER_ID) == (True, frame.jpeg)


async def test_subscribe_uses_one_registry_hub(monkeypatch):
    frame = native_frame(b"one")
    hub = FakeHub([frame])
    hub.subscribe = AsyncMock(return_value=hub.queue)
    registry = MagicMock()
    registry.get_or_create = AsyncMock(return_value=hub)
    monkeypatch.setattr(camera, "chamber_camera_hubs", registry)

    first_hub, first_queue = await camera._subscribe_chamber_camera(PRINTER_ID, "192.0.2.1", "12345678")
    second_hub, second_queue = await camera._subscribe_chamber_camera(PRINTER_ID, "192.0.2.1", "12345678")

    assert first_hub is second_hub is hub
    assert first_queue is second_queue is hub.queue
    assert registry.get_or_create.await_count == 2
    assert hub.subscribe.await_count == 2


async def test_web_and_snapshot_subscriptions_open_one_source(monkeypatch):
    registry = ChamberCameraHubRegistry()
    monkeypatch.setattr(camera, "chamber_camera_hubs", registry)
    connections = 0
    emitted = native_frame(b"shared-upstream")

    async def source(_ip_address, _access_code, stop_event):
        nonlocal connections
        connections += 1
        yield emitted
        await stop_event.wait()

    monkeypatch.setattr(camera, "generate_native_chamber_frames", source)

    web_hub, web_queue = await camera._subscribe_chamber_camera(PRINTER_ID, "192.0.2.1", "12345678")
    snapshot_hub, snapshot_queue = await camera._subscribe_chamber_camera(PRINTER_ID, "192.0.2.1", "12345678")

    assert await asyncio.wait_for(web_queue.get(), timeout=1) == emitted
    assert await asyncio.wait_for(snapshot_queue.get(), timeout=1) == emitted
    assert web_hub is snapshot_hub
    assert connections == 1

    await web_hub.unsubscribe(web_queue)
    await snapshot_hub.unsubscribe(snapshot_queue)
    await registry.stop_all()
