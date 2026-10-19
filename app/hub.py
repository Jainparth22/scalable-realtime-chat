"""The WebSockets attached to THIS node: ordering, gap repair and backpressure."""
import asyncio
import logging
import uuid
from collections import defaultdict

from .store import StoreUnavailable

log = logging.getLogger("chat.hub")
SLOW_CONSUMER_CLOSE = 1013  # "try again later"


class Connection:
    """One socket, one bounded outbound queue, one writer task.

    A client that cannot keep up fills its queue and is disconnected. It loses
    nothing: it reconnects and resumes from its last sequence number.
    """

    def __init__(self, ws, room: str, user: str, queue_size: int = 100,
                 send_timeout: float = 5.0):
        self.ws, self.room, self.user = ws, room, user
        self.id = uuid.uuid4().hex[:12]
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=queue_size)
        self.send_timeout = send_timeout
        self.last_seq = 0
        self.slow = False
        self.lock = asyncio.Lock()  # keeps replay and live delivery in order
        self.writer = asyncio.create_task(self._write())

    async def _write(self) -> None:
        try:
            while True:
                frame = await self.queue.get()
                await asyncio.wait_for(self.ws.send_json(frame), self.send_timeout)
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            self.slow = True
            await self._close(SLOW_CONSUMER_CLOSE)
        except Exception:
            await self._close(1011)

    async def _close(self, code: int) -> None:
        try:
            await asyncio.wait_for(self.ws.close(code=code), 1)
        except Exception:
            pass

    def offer(self, frame: dict) -> bool:
        """Never blocks, so one slow client cannot delay the others."""
        try:
            self.queue.put_nowait(frame)
            return True
        except asyncio.QueueFull:
            if not self.slow:
                self.slow = True
                self.writer.cancel()
                self._closer = asyncio.create_task(self._close(SLOW_CONSUMER_CLOSE))
            return False


class Hub:
    def __init__(self, store, replay_limit: int = 500):
        self.store, self.replay_limit = store, replay_limit
        self.rooms: dict[str, set] = defaultdict(set)
        self.slow_disconnects = 0
        self.gaps_repaired = 0

    def add(self, conn: Connection) -> None:
        self.rooms[conn.room].add(conn)

    def remove(self, conn: Connection) -> None:
        self.rooms[conn.room].discard(conn)
        if conn.slow:
            self.slow_disconnects += 1
        conn.writer.cancel()

    async def replay(self, conn: Connection) -> None:
        """Send everything after conn.last_seq. Caller holds conn.lock."""
        messages = await self.store.history(conn.room, conn.last_seq, self.replay_limit)
        if not messages:
            return
        if messages[0]["seq"] > conn.last_seq + 1 and conn.last_seq:
            conn.offer({"type": "gap", "from_seq": conn.last_seq + 1,
                        "to_seq": messages[0]["seq"] - 1})  # older than retention
        if conn.offer({"type": "history", "messages": messages}):
            conn.last_seq = messages[-1]["seq"]

    async def on_event(self, event: dict) -> None:
        for conn in list(self.rooms.get(event["room_id"], ())):
            if event["type"] != "message":
                conn.offer(event)
                continue
            async with conn.lock:
                if event["seq"] <= conn.last_seq:
                    continue
                if event["seq"] == conn.last_seq + 1:
                    if conn.offer(event):
                        conn.last_seq = event["seq"]
                    continue
                try:  # a signal was lost or reordered: read the history instead
                    self.gaps_repaired += 1
                    await self.replay(conn)
                except StoreUnavailable:
                    log.warning("gap repair deferred for %s", conn.id)

    async def resync(self) -> None:
        """After (re)subscribing, catch every local client up from the history."""
        for conns in list(self.rooms.values()):
            for conn in list(conns):
                async with conn.lock:
                    try:
                        await self.replay(conn)
                    except StoreUnavailable:
                        return
