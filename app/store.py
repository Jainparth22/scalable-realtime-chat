"""Where messages, cursors, presence and accounts live.

MemoryStore: one process, lost on restart.
RedisStore:  shared by every node. Redis Pub/Sub only SIGNALS new messages; the
             history sorted set is what clients are replayed from.
"""
import asyncio
import json
import logging
import time
from collections import defaultdict
from typing import Awaitable, Callable

import redis.asyncio as aioredis
from redis.exceptions import RedisError

log = logging.getLogger("chat.store")
Handler = Callable[[dict], Awaitable[None]]


class StoreUnavailable(Exception):
    pass


class MemoryStore:
    name = "memory"
    connected = True

    def __init__(self, retention: int = 500, presence_ttl: float = 45):
        self.retention, self.presence_ttl = retention, presence_ttl
        self._seq = defaultdict(int)
        self._history = defaultdict(list)
        self._dedup: dict = {}
        self._cursor: dict = {}
        self._presence = defaultdict(dict)  # room -> {(user, conn_id): expires}
        self._users: dict = {}
        self._rooms: set = set()
        self._handler: Handler | None = None

    async def start(self, handler: Handler, resync) -> None:
        self._handler = handler

    async def stop(self) -> None:
        pass

    async def append(self, room, user, message_id, text) -> tuple[dict, bool]:
        key = (room, user, message_id)
        if key in self._dedup:
            return self._dedup[key], True
        self._seq[room] += 1
        message = {"type": "message", "room_id": room, "user_id": user,
                   "message_id": message_id, "text": text, "seq": self._seq[room],
                   "ts": time.time()}
        self._dedup[key] = message
        history = self._history[room]
        history.append(message)
        del history[:-self.retention]
        if len(self._dedup) > self.retention * 20:
            self._dedup.pop(next(iter(self._dedup)))
        await self.publish(message)
        return message, False

    async def publish(self, event: dict) -> None:
        if self._handler:
            await self._handler(event)

    async def history(self, room, after_seq: int, limit: int) -> list:
        return [m for m in self._history[room] if m["seq"] > after_seq][:limit]

    async def head(self, room) -> int:
        return self._seq[room]

    async def ack(self, room, user, seq: int) -> None:
        self._cursor[(room, user)] = max(seq, self._cursor.get((room, user), 0))

    async def cursor(self, room, user) -> int | None:
        return self._cursor.get((room, user))

    async def touch(self, room, user, conn_id) -> None:
        self._presence[room][(user, conn_id)] = time.time() + self.presence_ttl

    async def leave(self, room, user, conn_id) -> None:
        self._presence[room].pop((user, conn_id), None)

    async def online(self, room) -> list:
        now = time.time()
        return sorted({u for (u, _), exp in self._presence[room].items() if exp > now})

    async def create_user(self, user, record: str) -> bool:
        return self._users.setdefault(user, record) is record

    async def user(self, user) -> str | None:
        return self._users.get(user)

    async def add_room(self, room) -> bool:
        added = room not in self._rooms
        self._rooms.add(room)
        return added

    async def rooms(self) -> list:
        return sorted(self._rooms)


# Atomic in Redis: dedup, assign sequence, store, trim and publish. Because one
# script does all of it, publish order equals sequence order within a room.
APPEND = """
local previous = redis.call('GET', KEYS[3])
if previous then return {previous, 1} end
local message = cjson.decode(ARGV[1])
message.seq = redis.call('INCR', KEYS[1])
local t = redis.call('TIME')
message.ts = t[1] + t[2] / 1000000
local encoded = cjson.encode(message)
redis.call('ZADD', KEYS[2], message.seq, encoded)
redis.call('ZREMRANGEBYRANK', KEYS[2], 0, -(tonumber(ARGV[2]) + 1))
redis.call('SET', KEYS[3], encoded, 'EX', 86400)
redis.call('PUBLISH', ARGV[3], encoded)
return {encoded, 0}
"""

MAX_ACK = """
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if tonumber(ARGV[1]) > current or redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('SET', KEYS[1], ARGV[1])
end
return 1
"""


class RedisStore:
    name = "redis"

    def __init__(self, url: str, retention: int = 500, presence_ttl: float = 45,
                 prefix: str = "chat", timeout: float = 2.0):
        self.retention, self.presence_ttl, self.prefix = retention, presence_ttl, prefix
        self.client = aioredis.from_url(url, decode_responses=True, socket_timeout=timeout,
                                        socket_connect_timeout=timeout)
        self._listen_client = aioredis.from_url(url, decode_responses=True,
                                                socket_connect_timeout=timeout)
        self._append = self.client.register_script(APPEND)
        self._ack = self.client.register_script(MAX_ACK)
        self._task: asyncio.Task | None = None
        self.connected = False
        self.subscribed = asyncio.Event()

    def key(self, *parts) -> str:
        return ":".join((self.prefix, *parts))

    async def _guard(self, operation):
        try:
            return await operation
        except (RedisError, OSError) as exc:
            log.warning("redis error: %s", exc)
            raise StoreUnavailable(str(exc)) from exc

    async def start(self, handler: Handler, resync) -> None:
        self._task = asyncio.create_task(self._listen(handler, resync))

    async def _listen(self, handler: Handler, resync) -> None:
        delay = 0.2
        while True:
            pubsub = self._listen_client.pubsub()
            try:
                await pubsub.psubscribe(self.key("events", "*"))
                async for item in pubsub.listen():
                    if item["type"] == "psubscribe":
                        self.connected, delay = True, 0.2
                        self.subscribed.set()
                        await resync()  # whatever we missed is in the history
                    elif item["type"] == "pmessage":
                        try:
                            await handler(json.loads(item["data"]))
                        except Exception:
                            log.exception("could not deliver event")
            except (RedisError, OSError) as exc:
                log.warning("subscription lost, retrying in %.1fs: %s", delay, exc)
            finally:
                self.connected = False
                self.subscribed.clear()
                try:
                    await pubsub.aclose()
                except (RedisError, OSError):
                    pass
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5)  # exponential backoff, capped

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self.client.aclose()
        await self._listen_client.aclose()

    async def append(self, room, user, message_id, text) -> tuple[dict, bool]:
        body = json.dumps({"type": "message", "room_id": room, "user_id": user,
                           "message_id": message_id, "text": text})
        encoded, duplicate = await self._guard(self._append(
            keys=[self.key("seq", room), self.key("history", room),
                  self.key("dedup", room, user, message_id)],
            args=[body, self.retention, self.key("events", room)]))
        return json.loads(encoded), bool(duplicate)

    async def publish(self, event: dict) -> None:
        await self._guard(self.client.publish(self.key("events", event["room_id"]),
                                              json.dumps(event)))

    async def history(self, room, after_seq: int, limit: int) -> list:
        raw = await self._guard(self.client.zrangebyscore(
            self.key("history", room), f"({after_seq}", "+inf", start=0, num=limit))
        return [json.loads(m) for m in raw]

    async def head(self, room) -> int:
        return int(await self._guard(self.client.get(self.key("seq", room))) or 0)

    async def ack(self, room, user, seq: int) -> None:
        await self._guard(self._ack(keys=[self.key("cursor", room, user)], args=[seq]))

    async def cursor(self, room, user) -> int | None:
        value = await self._guard(self.client.get(self.key("cursor", room, user)))
        return None if value is None else int(value)

    async def touch(self, room, user, conn_id) -> None:
        await self._guard(self.client.zadd(
            self.key("presence", room), {f"{user}|{conn_id}": time.time() + self.presence_ttl}))

    async def leave(self, room, user, conn_id) -> None:
        await self._guard(self.client.zrem(self.key("presence", room), f"{user}|{conn_id}"))

    async def online(self, room) -> list:
        key = self.key("presence", room)
        await self._guard(self.client.zremrangebyscore(key, "-inf", time.time()))
        members = await self._guard(self.client.zrange(key, 0, -1))
        return sorted({m.split("|")[0] for m in members})

    async def create_user(self, user, record: str) -> bool:
        return bool(await self._guard(self.client.hsetnx(self.key("users"), user, record)))

    async def user(self, user) -> str | None:
        return await self._guard(self.client.hget(self.key("users"), user))

    async def add_room(self, room) -> bool:
        return bool(await self._guard(self.client.sadd(self.key("rooms"), room)))

    async def rooms(self) -> list:
        return sorted(await self._guard(self.client.smembers(self.key("rooms"))))
