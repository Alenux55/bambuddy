"""Slicer-facing native TLS server for shared port-6000 chamber cameras."""

from __future__ import annotations

import asyncio
import logging
import ssl
from pathlib import Path

from backend.app.services.camera import (
    CHAMBER_AUTH_PAYLOAD_SIZE,
    generate_native_chamber_frames,
    validate_chamber_auth_payload,
)
from backend.app.services.chamber_camera_hub import (
    ChamberCameraHub,
    ChamberCameraHubRegistry,
    NativeChamberFrame,
    chamber_camera_hubs,
)

logger = logging.getLogger(__name__)

DEFAULT_AUTH_TIMEOUT = 10.0
DEFAULT_WRITE_TIMEOUT = 10.0


class ChamberCameraFanoutServer:
    """Serve native chamber-camera packets to independent TLS clients."""

    def __init__(
        self,
        *,
        printer_id: int,
        target_host: str,
        target_access_code: str,
        access_code: str,
        cert_path: Path,
        key_path: Path,
        bind_address: str = "0.0.0.0",  # nosec B104
        listen_port: int = 6000,
        hub_registry: ChamberCameraHubRegistry = chamber_camera_hubs,
        auth_timeout: float = DEFAULT_AUTH_TIMEOUT,
        write_timeout: float = DEFAULT_WRITE_TIMEOUT,
    ) -> None:
        self.printer_id = printer_id
        self.target_host = target_host
        self.target_access_code = target_access_code
        self.access_code = access_code
        self.cert_path = cert_path
        self.key_path = key_path
        self.bind_address = bind_address
        self.listen_port = listen_port
        self.hub_registry = hub_registry
        self.auth_timeout = auth_timeout
        self.write_timeout = write_timeout

        self.ready = asyncio.Event()
        self._server: asyncio.Server | None = None
        self._running = False
        self._clients: dict[asyncio.Task[None], asyncio.StreamWriter] = {}

    @property
    def bound_port(self) -> int | None:
        if self._server is None or not self._server.sockets:
            return None
        return int(self._server.sockets[0].getsockname()[1])

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def _create_ssl_context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(str(self.cert_path), str(self.key_path))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.verify_mode = ssl.CERT_NONE
        context.set_ciphers("DEFAULT:AES256-GCM-SHA384:AES128-GCM-SHA256")
        return context

    async def start(self) -> None:
        """Bind the TLS listener and serve until cancelled or stopped."""
        if self._running:
            return
        self._running = True
        try:
            self._server = await asyncio.start_server(
                self._handle_client,
                self.bind_address,
                self.listen_port,
                ssl=self._create_ssl_context(),
            )
            self.ready.set()
            logger.info(
                "Native chamber camera server listening on %s:%s for printer %s",
                self.bind_address,
                self.bound_port,
                self.printer_id,
            )
            await self._server.serve_forever()
        except asyncio.CancelledError:
            raise
        finally:
            self.ready.set()
            await self.stop()

    async def stop(self) -> None:
        """Stop accepting clients and close every active downstream session."""
        self._running = False
        server = self._server
        self._server = None
        if server is not None:
            server.close()
            await server.wait_closed()

        current = asyncio.current_task()
        clients = [(task, writer) for task, writer in self._clients.items() if task is not current]
        for task, writer in clients:
            writer.close()
            task.cancel()
        if clients:
            await asyncio.gather(*(task for task, _writer in clients), return_exceptions=True)

    async def _subscribe(self) -> tuple[ChamberCameraHub, asyncio.Queue[NativeChamberFrame]]:
        def source_factory(stop_event: asyncio.Event):
            return generate_native_chamber_frames(self.target_host, self.target_access_code, stop_event)

        hub = await self.hub_registry.get_or_create(self.printer_id, source_factory)
        try:
            queue = await hub.subscribe()
        except RuntimeError:
            hub = await self.hub_registry.get_or_create(self.printer_id, source_factory)
            queue = await hub.subscribe()
        return hub, queue

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is None:  # pragma: no cover - asyncio server callbacks always run in a task
            writer.close()
            return
        self._clients[task] = writer
        peer = writer.get_extra_info("peername")
        hub: ChamberCameraHub | None = None
        queue: asyncio.Queue[NativeChamberFrame] | None = None
        disconnect_task: asyncio.Task[bytes] | None = None
        frame_task: asyncio.Task[NativeChamberFrame] | None = None
        try:
            auth_payload = await asyncio.wait_for(
                reader.readexactly(CHAMBER_AUTH_PAYLOAD_SIZE),
                timeout=self.auth_timeout,
            )
            if not validate_chamber_auth_payload(auth_payload, self.access_code):
                logger.warning("Rejected native chamber camera authentication from %s", peer)
                return

            hub, queue = await self._subscribe()
            disconnect_task = asyncio.create_task(reader.read(1))

            while True:
                frame_task = asyncio.create_task(queue.get())
                done, _pending = await asyncio.wait(
                    (frame_task, disconnect_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if disconnect_task in done:
                    frame_task.cancel()
                    await asyncio.gather(frame_task, return_exceptions=True)
                    break

                frame = frame_task.result()
                frame_task = None
                # The physical chamber-camera server emits the 16-byte frame
                # header separately from the JPEG payload.  Some clients (in
                # particular ha-bambulab) rely on that TLS record boundary.
                writer.write(frame.header)
                await asyncio.wait_for(writer.drain(), timeout=self.write_timeout)
                writer.write(frame.jpeg)
                await asyncio.wait_for(writer.drain(), timeout=self.write_timeout)
        except (TimeoutError, asyncio.IncompleteReadError, ConnectionError, ssl.SSLError, OSError) as exc:
            logger.debug("Native chamber camera client %s disconnected: %s", peer, type(exc).__name__)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Native chamber camera client handler failed for %s", peer)
        finally:
            if frame_task is not None and not frame_task.done():
                frame_task.cancel()
                await asyncio.gather(frame_task, return_exceptions=True)
            if disconnect_task is not None and not disconnect_task.done():
                disconnect_task.cancel()
                await asyncio.gather(disconnect_task, return_exceptions=True)
            if hub is not None and queue is not None:
                await hub.unsubscribe(queue)
            self._clients.pop(task, None)
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
