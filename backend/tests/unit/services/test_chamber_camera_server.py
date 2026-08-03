"""Native TLS virtual-printer chamber-camera server tests."""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl
import struct
from pathlib import Path

import pytest

from backend.app.api.routes import camera as camera_routes
from backend.app.services.camera import _create_chamber_auth_payload, validate_chamber_auth_payload
from backend.app.services.chamber_camera_hub import ChamberCameraHubRegistry, NativeChamberFrame
from backend.app.services.virtual_printer import chamber_camera_server as server_module
from backend.app.services.virtual_printer.chamber_camera_server import ChamberCameraFanoutServer

pytestmark = pytest.mark.asyncio

PRINTER_ID = 9901
ACCESS_CODE = "12345678"


def native_frame(payload: bytes) -> NativeChamberFrame:
    jpeg = b"\xff\xd8" + payload + b"\xff\xd9"
    return NativeChamberFrame(header=struct.pack("<I", len(jpeg)) + bytes(12), jpeg=jpeg)


def client_ssl_context() -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


async def wait_until(predicate, timeout: float = 1.0) -> None:
    async def poll():
        while not predicate():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(poll(), timeout=timeout)


async def start_server(ftp_certs, registry, **kwargs):
    cert_path, key_path = ftp_certs
    server = ChamberCameraFanoutServer(
        printer_id=PRINTER_ID,
        target_host="192.0.2.10",
        target_access_code="physical",
        access_code=ACCESS_CODE,
        cert_path=Path(cert_path),
        key_path=Path(key_path),
        bind_address="127.0.0.1",
        listen_port=0,
        hub_registry=registry,
        **kwargs,
    )
    task = asyncio.create_task(server.start())
    await asyncio.wait_for(server.ready.wait(), timeout=2)
    assert server.bound_port is not None
    return server, task


async def stop_server(server, task, writers=()):
    for writer in writers:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
    await server.stop()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await server.hub_registry.stop_all()


async def test_two_tls_clients_receive_native_packets_from_one_source(ftp_certs, monkeypatch):
    registry = ChamberCameraHubRegistry()
    release = asyncio.Event()
    connections = 0
    frame = native_frame(b"fanout")

    async def source(_host, _code, stop_event):
        nonlocal connections
        connections += 1
        await release.wait()
        yield frame
        await stop_event.wait()

    monkeypatch.setattr(server_module, "generate_native_chamber_frames", source)
    server, task = await start_server(ftp_certs, registry)
    reader1, writer1 = await asyncio.open_connection(
        "127.0.0.1", server.bound_port, ssl=client_ssl_context()
    )
    reader2, writer2 = await asyncio.open_connection(
        "127.0.0.1", server.bound_port, ssl=client_ssl_context()
    )
    try:
        assert writer1.get_extra_info("ssl_object").getpeercert(binary_form=True)
        writer1.write(_create_chamber_auth_payload(ACCESS_CODE))
        writer2.write(_create_chamber_auth_payload(ACCESS_CODE))
        await writer1.drain()
        await writer2.drain()
        await wait_until(
            lambda: registry.get(PRINTER_ID) is not None and registry.get(PRINTER_ID).subscriber_count == 2
        )

        release.set()
        first, second = await asyncio.gather(
            reader1.readexactly(len(frame.packet)),
            reader2.readexactly(len(frame.packet)),
        )

        assert first == second == frame.packet
        assert connections == 1
    finally:
        await stop_server(server, task, (writer1, writer2))


async def test_tls_frame_header_is_delivered_separately_for_home_assistant(ftp_certs, monkeypatch):
    """Match the physical printer's framing expected by ha-bambulab."""
    registry = ChamberCameraHubRegistry()
    release = asyncio.Event()
    frame = native_frame(b"home-assistant")

    async def source(_host, _code, stop_event):
        await release.wait()
        yield frame
        await stop_event.wait()

    def receive_like_home_assistant(port: int) -> tuple[bytes, bytes | None]:
        context = client_ssl_context()
        with (
            socket.create_connection(("127.0.0.1", port), timeout=2) as sock,
            context.wrap_socket(sock, server_hostname="127.0.0.1") as tls_sock,
        ):
            tls_sock.sendall(_create_chamber_auth_payload(ACCESS_CODE))
            first_read = tls_sock.recv(4096)
            if len(first_read) != 16:
                return first_read, None

            payload_size = int.from_bytes(first_read[:4], byteorder="little")
            image = bytearray()
            while len(image) < payload_size:
                image.extend(tls_sock.recv(4096))
            return first_read, bytes(image)

    monkeypatch.setattr(server_module, "generate_native_chamber_frames", source)
    server, task = await start_server(ftp_certs, registry)
    client_task = asyncio.create_task(asyncio.to_thread(receive_like_home_assistant, server.bound_port))
    try:
        await wait_until(
            lambda: registry.get(PRINTER_ID) is not None and registry.get(PRINTER_ID).subscriber_count == 1
        )
        release.set()
        header, jpeg = await asyncio.wait_for(client_task, timeout=2)

        assert header == frame.header
        assert jpeg == frame.jpeg
    finally:
        if not client_task.done():
            client_task.cancel()
        await asyncio.gather(client_task, return_exceptions=True)
        await stop_server(server, task)


async def test_web_and_two_tls_clients_share_one_upstream(ftp_certs, monkeypatch):
    """All chamber-camera consumers share one physical port-6000 source."""
    registry = ChamberCameraHubRegistry()
    release = asyncio.Event()
    connections = 0
    frame = native_frame(b"web-and-slicers")

    async def source(_host, _code, stop_event):
        nonlocal connections
        connections += 1
        await release.wait()
        yield frame
        await stop_event.wait()

    monkeypatch.setattr(camera_routes, "chamber_camera_hubs", registry)
    monkeypatch.setattr(camera_routes, "generate_native_chamber_frames", source)
    monkeypatch.setattr(server_module, "generate_native_chamber_frames", source)

    server, task = await start_server(ftp_certs, registry)
    web_hub, web_queue = await camera_routes._subscribe_chamber_camera(
        PRINTER_ID,
        "192.0.2.10",
        "physical",
    )
    reader1, writer1 = await asyncio.open_connection(
        "127.0.0.1", server.bound_port, ssl=client_ssl_context()
    )
    reader2, writer2 = await asyncio.open_connection(
        "127.0.0.1", server.bound_port, ssl=client_ssl_context()
    )
    try:
        writer1.write(_create_chamber_auth_payload(ACCESS_CODE))
        writer2.write(_create_chamber_auth_payload(ACCESS_CODE))
        await writer1.drain()
        await writer2.drain()
        await wait_until(lambda: web_hub.subscriber_count == 3)

        release.set()
        web_frame, first, second = await asyncio.gather(
            web_queue.get(),
            reader1.readexactly(len(frame.packet)),
            reader2.readexactly(len(frame.packet)),
        )

        assert web_frame == frame
        assert first == second == frame.packet
        assert camera_routes.live_frame_for_capture(PRINTER_ID) == (True, frame.jpeg)
        assert connections == 1
    finally:
        await web_hub.unsubscribe(web_queue)
        await stop_server(server, task, (writer1, writer2))


async def test_invalid_access_code_is_rejected_without_subscribing(ftp_certs, caplog):
    registry = ChamberCameraHubRegistry()
    server, task = await start_server(ftp_certs, registry)
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", server.bound_port, ssl=client_ssl_context()
    )
    try:
        with caplog.at_level(logging.WARNING):
            writer.write(_create_chamber_auth_payload("bad-code"))
            await writer.drain()
            assert await asyncio.wait_for(reader.read(), timeout=1) == b""

        assert registry.get(PRINTER_ID) is None
        assert "bad-code" not in caplog.text
        assert ACCESS_CODE not in caplog.text
    finally:
        await stop_server(server, task, (writer,))


@pytest.mark.parametrize("offset", [0, 4, 16, 48])
async def test_authentication_rejects_modified_protocol_fields(offset):
    payload = bytearray(_create_chamber_auth_payload(ACCESS_CODE))
    payload[offset] ^= 0x01

    assert validate_chamber_auth_payload(bytes(payload), ACCESS_CODE) is False


async def test_authentication_requires_exact_packet_length():
    payload = _create_chamber_auth_payload(ACCESS_CODE)

    assert validate_chamber_auth_payload(payload, ACCESS_CODE) is True
    assert validate_chamber_auth_payload(payload[:-1], ACCESS_CODE) is False
    assert validate_chamber_auth_payload(payload + b"\x00", ACCESS_CODE) is False


async def test_incomplete_authentication_times_out(ftp_certs):
    registry = ChamberCameraHubRegistry()
    server, task = await start_server(ftp_certs, registry, auth_timeout=0.05)
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", server.bound_port, ssl=client_ssl_context()
    )
    try:
        writer.write(b"partial")
        await writer.drain()
        assert await asyncio.wait_for(reader.read(), timeout=1) == b""
        assert registry.get(PRINTER_ID) is None
    finally:
        await stop_server(server, task, (writer,))


class FakeReader:
    async def readexactly(self, _size):
        return _create_chamber_auth_payload(ACCESS_CODE)

    async def read(self, _size):
        await asyncio.Event().wait()


class FakeWriter:
    def __init__(self, *, block_drain: bool = False):
        self.packets = []
        self.closed = False
        self._drain_gate = asyncio.Event()
        if not block_drain:
            self._drain_gate.set()

    def get_extra_info(self, _name):
        return None

    def write(self, packet):
        self.packets.append(packet)

    async def drain(self):
        await self._drain_gate.wait()

    def close(self):
        self.closed = True
        self._drain_gate.set()

    async def wait_closed(self):
        return None


async def test_blocked_client_does_not_delay_other_client(monkeypatch, tmp_path):
    registry = ChamberCameraHubRegistry()
    release = asyncio.Event()
    produced = asyncio.Event()
    frames = [native_frame(str(index).encode()) for index in range(10)]

    async def source(_host, _code, stop_event):
        await release.wait()
        for frame in frames:
            yield frame
            await asyncio.sleep(0)
        produced.set()
        await stop_event.wait()

    monkeypatch.setattr(server_module, "generate_native_chamber_frames", source)
    server = ChamberCameraFanoutServer(
        printer_id=PRINTER_ID,
        target_host="192.0.2.10",
        target_access_code="physical",
        access_code=ACCESS_CODE,
        cert_path=tmp_path / "unused.crt",
        key_path=tmp_path / "unused.key",
        hub_registry=registry,
        write_timeout=60,
    )
    slow_writer = FakeWriter(block_drain=True)
    healthy_writer = FakeWriter()
    slow_task = asyncio.create_task(server._handle_client(FakeReader(), slow_writer))
    healthy_task = asyncio.create_task(server._handle_client(FakeReader(), healthy_writer))
    try:
        await wait_until(
            lambda: registry.get(PRINTER_ID) is not None and registry.get(PRINTER_ID).subscriber_count == 2
        )
        release.set()
        await asyncio.wait_for(produced.wait(), timeout=1)
        await wait_until(lambda: healthy_writer.packets[-2:] == [frames[-1].header, frames[-1].jpeg])

        assert slow_writer.packets
        assert healthy_writer.packets[-2:] == [frames[-1].header, frames[-1].jpeg]
    finally:
        slow_task.cancel()
        healthy_task.cancel()
        await asyncio.gather(slow_task, healthy_task, return_exceptions=True)
        await registry.stop_all()
