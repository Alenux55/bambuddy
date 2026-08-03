"""Native port-6000 chamber-camera protocol tests."""

import asyncio
import struct
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend.app.services import camera
from backend.app.services.chamber_camera_hub import NativeChamberFrame

pytestmark = pytest.mark.asyncio


def make_reader(data: bytes) -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    return reader


def make_packet(jpeg: bytes, metadata: bytes = bytes.fromhex("0102030405060708090a0b0c")) -> bytes:
    return struct.pack("<I", len(jpeg)) + metadata + jpeg


async def test_native_reader_preserves_exact_header_and_jpeg():
    jpeg = b"\xff\xd8camera-data\xff\xd9"
    packet = make_packet(jpeg)

    frame = await camera.read_next_native_chamber_frame(make_reader(packet))

    assert frame == NativeChamberFrame(header=packet[:16], jpeg=jpeg)
    assert frame.packet == packet


async def test_legacy_reader_still_returns_only_jpeg():
    jpeg = b"\xff\xd8legacy\xff\xd9"

    assert await camera.read_next_chamber_frame(make_reader(make_packet(jpeg))) == jpeg


@pytest.mark.parametrize("payload_size", [0, camera.MAX_CHAMBER_FRAME_SIZE + 1])
async def test_native_reader_rejects_invalid_payload_sizes(payload_size):
    header = struct.pack("<I", payload_size) + bytes(12)

    assert await camera.read_next_native_chamber_frame(make_reader(header)) is None


async def test_native_reader_rejects_non_jpeg_payload():
    payload = b"not-a-jpeg"

    assert await camera.read_next_native_chamber_frame(make_reader(make_packet(payload))) is None


async def test_native_source_closes_connection_before_reconnecting(monkeypatch):
    stop = asyncio.Event()
    first_reader = make_reader(make_packet(b"\xff\xd8one\xff\xd9"))
    second_reader = make_reader(make_packet(b"\xff\xd8two\xff\xd9"))
    first_writer = MagicMock()
    first_writer.wait_closed = AsyncMock()
    second_writer = MagicMock()
    second_writer.wait_closed = AsyncMock()
    connections = [(first_reader, first_writer), (second_reader, second_writer)]

    async def connect(*_args, **_kwargs):
        if len(connections) == 1:
            first_writer.wait_closed.assert_awaited_once()
        return connections.pop(0)

    monkeypatch.setattr(camera, "generate_chamber_image_stream", connect)
    source = camera.generate_native_chamber_frames(
        "192.0.2.10",
        "12345678",
        stop,
        reconnect_delay=0,
    )

    assert (await anext(source)).jpeg == b"\xff\xd8one\xff\xd9"
    assert (await anext(source)).jpeg == b"\xff\xd8two\xff\xd9"
    stop.set()
    await source.aclose()

    first_writer.close.assert_called_once()
    first_writer.wait_closed.assert_awaited_once()
    second_writer.close.assert_called_once()
    second_writer.wait_closed.assert_awaited_once()


async def test_native_source_stops_during_reconnect_delay(monkeypatch):
    stop = asyncio.Event()
    attempted = asyncio.Event()

    async def failed_connect(*_args, **_kwargs):
        attempted.set()
        return None

    monkeypatch.setattr(camera, "generate_chamber_image_stream", failed_connect)
    source = camera.generate_native_chamber_frames(
        "192.0.2.10",
        "12345678",
        stop,
        reconnect_delay=60,
    )
    pending_frame = asyncio.create_task(anext(source))
    await attempted.wait()
    stop.set()

    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(pending_frame, timeout=1)
