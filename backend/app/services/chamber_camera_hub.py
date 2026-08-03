"""Shared raw-frame fan-out for Bambu chamber cameras.

The hub owns one upstream frame source for a physical printer and distributes
complete native chamber-camera frames to independent bounded subscriber
queues.  Protocol parsing and TLS connection setup are intentionally supplied
by an injected source factory; :mod:`backend.app.services.camera` provides the
production adapter.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)

DEFAULT_SUBSCRIBER_QUEUE_SIZE = 4
DEFAULT_IDLE_GRACE_SECONDS = 5.0
DEFAULT_TEARDOWN_TIMEOUT_SECONDS = 10.0


@dataclass(frozen=True, slots=True)
class NativeChamberFrame:
    """One complete frame from the native port-6000 protocol."""

    header: bytes
    jpeg: bytes

    @property
    def packet(self) -> bytes:
        """Return the exact bytes written to a native downstream client."""
        return self.header + self.jpeg


FrameSource = Callable[[asyncio.Event], AsyncGenerator[NativeChamberFrame, None]]


class ChamberCameraHub:
    """Fan out one physical chamber-camera source to many consumers."""

    def __init__(
        self,
        printer_id: int,
        source_factory: FrameSource,
        *,
        queue_size: int = DEFAULT_SUBSCRIBER_QUEUE_SIZE,
        idle_grace_seconds: float = DEFAULT_IDLE_GRACE_SECONDS,
        predecessor: ChamberCameraHub | None = None,
    ) -> None:
        if queue_size < 1:
            raise ValueError("queue_size must be at least 1")

        self.printer_id = printer_id
        self._source_factory = source_factory
        self._queue_size = queue_size
        self._idle_grace_seconds = idle_grace_seconds
        self._predecessor = predecessor

        self._lock = asyncio.Lock()
        self._subscribers: set[asyncio.Queue[NativeChamberFrame]] = set()
        self._pump_task: asyncio.Task[None] | None = None
        self._grace_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._stopped = False
        self._latest_frame: NativeChamberFrame | None = None
        self._teardown_complete = asyncio.Event()

    @property
    def stopped(self) -> bool:
        return self._stopped

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    @property
    def latest_frame(self) -> NativeChamberFrame | None:
        return self._latest_frame

    async def subscribe(self) -> asyncio.Queue[NativeChamberFrame]:
        """Add a subscriber and start the single upstream pump if necessary."""
        async with self._lock:
            if self._stopped:
                raise RuntimeError(f"chamber camera hub {self.printer_id} is stopped")

            if self._grace_task is not None and not self._grace_task.done():
                self._grace_task.cancel()
                self._grace_task = None

            queue: asyncio.Queue[NativeChamberFrame] = asyncio.Queue(maxsize=self._queue_size)
            self._subscribers.add(queue)
            if self._latest_frame is not None:
                queue.put_nowait(self._latest_frame)

            if self._pump_task is None or self._pump_task.done():
                self._stop_event = asyncio.Event()
                self._pump_task = asyncio.create_task(
                    self._pump(),
                    name=f"chamber-camera-hub-{self.printer_id}",
                )
            return queue

    async def unsubscribe(self, queue: asyncio.Queue[NativeChamberFrame]) -> int:
        """Remove a subscriber and schedule idle teardown for the last one."""
        async with self._lock:
            self._subscribers.discard(queue)
            remaining = len(self._subscribers)
            if remaining == 0 and not self._stopped and self._grace_task is None:
                self._grace_task = asyncio.create_task(
                    self._stop_after_grace(),
                    name=f"chamber-camera-hub-grace-{self.printer_id}",
                )
            return remaining

    async def stop(self) -> None:
        """Stop the hub, its upstream source, and all pending lifecycle tasks."""
        async with self._lock:
            if self._stopped and self._pump_task is None:
                return
            self._stopped = True
            self._stop_event.set()
            pump_task = self._pump_task
            self._pump_task = None
            grace_task = self._grace_task
            self._grace_task = None
            self._subscribers.clear()

        if grace_task is not None and grace_task is not asyncio.current_task():
            grace_task.cancel()
        if pump_task is not None and not pump_task.done():
            pump_task.cancel()
            try:
                await pump_task
            except (asyncio.CancelledError, Exception):
                pass
        self._teardown_complete.set()

    async def wait_until_torn_down(self) -> None:
        await self._teardown_complete.wait()

    async def _stop_after_grace(self) -> None:
        try:
            await asyncio.sleep(self._idle_grace_seconds)
            async with self._lock:
                if self._subscribers or self._stopped:
                    self._grace_task = None
                    return
            await self.stop()
        except asyncio.CancelledError:
            return

    async def _pump(self) -> None:
        try:
            predecessor = self._predecessor
            self._predecessor = None
            if predecessor is not None:
                try:
                    await asyncio.wait_for(
                        predecessor.wait_until_torn_down(),
                        timeout=DEFAULT_TEARDOWN_TIMEOUT_SECONDS,
                    )
                except TimeoutError:
                    logger.warning(
                        "Prior chamber camera hub for printer %s did not tear down in time",
                        self.printer_id,
                    )

            async for frame in self._source_factory(self._stop_event):
                async with self._lock:
                    if self._stopped:
                        break
                    self._latest_frame = frame
                    subscribers = tuple(self._subscribers)

                for queue in subscribers:
                    if queue.full():
                        try:
                            queue.get_nowait()
                        except asyncio.QueueEmpty:  # pragma: no cover - same event-loop turn
                            pass
                    try:
                        queue.put_nowait(frame)
                    except asyncio.QueueFull:  # pragma: no cover - same event-loop turn
                        pass
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Chamber camera hub pump crashed for printer %s", self.printer_id)


class ChamberCameraHubRegistry:
    """Process-local registry containing at most one live hub per printer."""

    def __init__(self) -> None:
        self._hubs: dict[int, ChamberCameraHub] = {}
        self._lock = asyncio.Lock()

    async def get_or_create(self, printer_id: int, source_factory: FrameSource) -> ChamberCameraHub:
        async with self._lock:
            existing = self._hubs.get(printer_id)
            if existing is not None and not existing.stopped:
                return existing
            hub = ChamberCameraHub(printer_id, source_factory, predecessor=existing)
            self._hubs[printer_id] = hub
            return hub

    def get(self, printer_id: int) -> ChamberCameraHub | None:
        hub = self._hubs.get(printer_id)
        return hub if hub is not None and not hub.stopped else None

    async def stop(self, printer_id: int) -> bool:
        async with self._lock:
            hub = self._hubs.get(printer_id)
        if hub is None or hub.stopped:
            return False
        await hub.stop()
        return True

    async def stop_all(self) -> None:
        async with self._lock:
            hubs = tuple(self._hubs.values())
        await asyncio.gather(*(hub.stop() for hub in hubs), return_exceptions=True)


chamber_camera_hubs = ChamberCameraHubRegistry()
