"""Redis tests need TEST_REDIS_URL (default redis://127.0.0.1:6379/15)."""
import asyncio
import json
import os
import socket
import subprocess
import sys
import time
import uuid

import httpx
import pytest
import redis
import websockets
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app.api import Settings, create_app
from app.hub import Connection, Hub
from app.store import MemoryStore, RedisStore, StoreUnavailable

REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://127.0.0.1:6379/15")
PASSWORD = "correct-horse"


def redis_available():
    try:
        return redis.from_url(REDIS_URL, socket_connect_timeout=0.5).ping()
    except Exception:
        return False


needs_redis = pytest.mark.skipif(not redis_available(), reason="no Redis at " + REDIS_URL)


def settings(**kw):
    base = dict(redis_url="", secret_key="s" * 32, messages_per_second=1000)
    return Settings(**{**base, **kw})


@pytest.fixture
def client():
    with TestClient(create_app(settings())) as c:
        yield c


def token(client, user):
    creds = {"user_id": user, "password": PASSWORD}
    client.post("/api/auth/register", json=creds)
    return client.post("/api/auth/token", json=creds).json()["access_token"]


def join(ws, tok, after=None):
    ws.send_json({"type": "auth", "token": tok, **({} if after is None else {"after": after})})
    return until(ws, "auth_ok")


def until(ws, kind):
    for _ in range(50):
        frame = ws.receive_json()
        if frame["type"] == kind:
            return frame
    raise AssertionError(f"no {kind} frame")


def send(ws, text, message_id=None):
    ws.send_json({"type": "message", "text": text, "message_id": message_id or uuid.uuid4().hex})
    return until(ws, "ack")


# ---- authentication and validation ---------------------------------------------
def test_websocket_requires_a_valid_token(client):
    with pytest.raises(WebSocketDisconnect) as exc, client.websocket_connect("/ws/general") as ws:
        ws.send_json({"type": "auth", "token": "junk"})
        ws.receive_json()
    assert exc.value.code == 4001


def test_user_identity_comes_from_the_token(client):
    with client.websocket_connect("/ws/general") as ws:
        join(ws, token(client, "alice"))
        ws.send_json({"type": "message", "text": "hi", "message_id": "m", "user_id": "bob"})
        assert until(ws, "ack")
    history = client.get("/api/rooms/general/messages",
                         headers={"Authorization": "Bearer " + token(client, "alice")})
    assert history.json()["messages"][0]["user_id"] == "alice"
    assert client.get("/api/rooms/general/messages").status_code == 401


def test_unknown_room_and_bad_messages(client):
    tok = token(client, "alice")
    with pytest.raises(WebSocketDisconnect), client.websocket_connect("/ws/nope") as ws:
        join(ws, tok)
    with client.websocket_connect("/ws/general") as ws:
        join(ws, tok)
        ws.send_json({"type": "message", "text": "x" * 3000, "message_id": "m"})
        assert until(ws, "error")["reason"] == "invalid_message"


def test_message_rate_limit():
    with TestClient(create_app(settings(messages_per_second=1))) as c:
        tok = token(c, "alice")
        with c.websocket_connect("/ws/general") as ws:
            join(ws, tok)
            for i in range(5):
                ws.send_json({"type": "message", "text": "x", "message_id": str(i)})
            assert until(ws, "error")["reason"] == "rate_limited"


# ---- ordering, deduplication, offline delivery --------------------------------------
def test_sequence_and_duplicates(client):
    with client.websocket_connect("/ws/general") as ws:
        join(ws, token(client, "alice"))
        first = send(ws, "a", "id-1")
        again = send(ws, "a", "id-1")
        second = send(ws, "b", "id-2")
    assert (first["seq"], again["seq"], second["seq"]) == (1, 1, 2)
    assert again["duplicate"]


def test_offline_user_receives_missed_messages_after_ack(client):
    alice, bob = token(client, "alice"), token(client, "bob")
    with client.websocket_connect("/ws/general") as ws:
        join(ws, bob)
        with client.websocket_connect("/ws/general") as a:
            join(a, alice)
            send(a, "seen")
        assert until(ws, "message")["text"] == "seen"
        ws.send_json({"type": "ack", "seq": 1})
        ws.send_json({"type": "heartbeat"})
        until(ws, "heartbeat_ack")
    with client.websocket_connect("/ws/general") as a:
        join(a, alice)
        for i in range(30):
            send(a, f"missed {i}")
    with client.websocket_connect("/ws/general") as ws:
        assert join(ws, bob)["resume_after"] == 1
        assert [m["seq"] for m in until(ws, "history")["messages"]] == list(range(2, 32))


def test_unacked_messages_are_delivered_again(client):
    alice, bob = token(client, "alice"), token(client, "bob")
    with client.websocket_connect("/ws/general") as a:
        join(a, alice)
        send(a, "important")
    for _ in range(2):  # never acknowledged, so it comes every time
        with client.websocket_connect("/ws/general") as ws:
            join(ws, bob)
            assert until(ws, "history")["messages"][0]["text"] == "important"


def test_ack_cannot_skip_ahead(client):
    tok = token(client, "alice")
    with client.websocket_connect("/ws/general") as ws:
        join(ws, tok)
        ws.send_json({"type": "ack", "seq": 10 ** 9})
        ws.send_json({"type": "heartbeat"})
        until(ws, "heartbeat_ack")
    with client.websocket_connect("/ws/general") as ws:
        assert join(ws, tok)["resume_after"] == 0


def test_idle_connection_is_closed_and_presence_cleared():
    with TestClient(create_app(settings(idle_timeout=0.3))) as c:
        with c.websocket_connect("/ws/general") as ws:
            join(ws, token(c, "alice"))
            with pytest.raises(WebSocketDisconnect):
                for _ in range(10):
                    ws.receive_json()
        assert c.get("/api/rooms/general/presence").json()["online"] == []


# ---- backpressure and gap repair ---------------------------------------------------------
class FakeSocket:
    def __init__(self, stuck=False):
        self.stuck, self.sent, self.closed = stuck, [], None

    async def send_json(self, frame):
        if self.stuck:
            await asyncio.sleep(3600)
        self.sent.append(frame)

    async def close(self, code=1000):
        self.closed = code

    def seqs(self):
        out = []
        for f in self.sent:
            out += [m["seq"] for m in f["messages"]] if f["type"] == "history" else \
                ([f["seq"]] if f["type"] == "message" else [])
        return out


def test_slow_consumer_is_dropped_without_delaying_others():
    async def scenario():
        store = MemoryStore()
        hub = Hub(store)
        await store.start(hub.on_event, hub.resync)
        slow = Connection(FakeSocket(stuck=True), "r", "slow", queue_size=5)
        fast = Connection(FakeSocket(), "r", "fast", queue_size=100)
        hub.add(slow)
        hub.add(fast)
        for i in range(20):
            await store.append("r", "u", str(i), "x")
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        assert slow.slow and slow.ws.closed == 1013
        assert fast.ws.seqs() == list(range(1, 21))
        hub.remove(slow)
        hub.remove(fast)
        assert hub.slow_disconnects == 1

    asyncio.run(scenario())


def test_lost_signal_is_repaired_from_history():
    async def scenario():
        store = MemoryStore()
        hub = Hub(store)
        conn = Connection(FakeSocket(), "r", "u")
        hub.add(conn)
        events = []

        async def capture(event):
            events.append(event)

        await store.start(capture, hub.resync)
        for i in range(3):
            await store.append("r", "a", str(i), "x")
        await hub.on_event(events[2])  # 1 and 2 never arrived
        await hub.on_event(events[0])  # late duplicate
        await asyncio.sleep(0.05)
        assert conn.ws.seqs() == [1, 2, 3]
        hub.remove(conn)

    asyncio.run(scenario())


def test_store_outage_reports_retry_and_not_ready():
    with TestClient(create_app(settings())) as c:
        tok = token(c, "alice")
        with c.websocket_connect("/ws/general") as ws:
            join(ws, tok)

            async def down(*_):
                raise StoreUnavailable("down")

            c.app.state.store.append = down
            ws.send_json({"type": "message", "text": "x", "message_id": "m1"})
            assert until(ws, "error") == {"type": "error", "reason": "unavailable_retry",
                                          "message_id": "m1"}
    with TestClient(create_app(settings(redis_url="redis://127.0.0.1:1/0"))) as c:
        assert c.get("/api/ready").status_code == 503
        assert c.get("/api/health").status_code == 200
        assert c.get("/api/rooms").status_code == 503


# ---- Redis ------------------------------------------------------------------------------
async def redis_nodes(n, **kw):
    prefix = "t" + uuid.uuid4().hex
    nodes = []
    for _ in range(n):
        store = RedisStore(REDIS_URL, prefix=prefix, timeout=5, **kw)
        hub = Hub(store)
        await store.start(hub.on_event, hub.resync)
        await asyncio.wait_for(store.subscribed.wait(), 10)
        nodes.append((store, hub))
    return nodes


async def wait_for(condition, timeout=10):
    deadline = time.time() + timeout
    while not condition():
        assert time.time() < deadline, "condition not met in time"
        await asyncio.sleep(0.02)


@needs_redis
def test_redis_sequence_is_unique_and_ordered_across_nodes():
    async def scenario():
        nodes = await redis_nodes(2)
        conns = []
        for store, hub in nodes:
            conn = Connection(FakeSocket(), "r", "w", queue_size=1000)
            hub.add(conn)
            conns.append(conn)
        results = await asyncio.gather(*[
            nodes[i % 2][0].append("r", "u", f"m{i}", "x") for i in range(100)])
        assert sorted(m["seq"] for m, _ in results) == list(range(1, 101))
        await wait_for(lambda: all(len(c.ws.seqs()) == 100 for c in conns))
        assert all(c.ws.seqs() == list(range(1, 101)) for c in conns)
        # a retry of the same message through the OTHER node is recognised
        message, duplicate = await nodes[1][0].append("r", "u", "m0", "x")
        assert duplicate and message["seq"] == results[0][0]["seq"]
        for store, _ in nodes:
            await store.stop()

    asyncio.run(scenario())


@needs_redis
def test_redis_messages_sent_while_subscription_is_down_are_recovered():
    async def scenario():
        (sender, _), (receiver, hub) = await redis_nodes(2)
        conn = Connection(FakeSocket(), "r", "w")
        hub.add(conn)
        await sender.append("r", "u", "m1", "x")
        await wait_for(lambda: conn.ws.seqs() == [1])
        await sender.client.execute_command("CLIENT", "KILL", "TYPE", "pubsub")
        await sender.append("r", "u", "m2", "published while nobody listens")
        await wait_for(lambda: conn.ws.seqs() == [1, 2])
        await sender.stop()
        await receiver.stop()

    asyncio.run(scenario())


@needs_redis
def test_redis_retention_presence_and_cursor():
    async def scenario():
        ((store, _),) = await redis_nodes(1, retention=5, presence_ttl=0.3)
        for i in range(12):
            await store.append("r", "u", str(i), "x")
        assert [m["seq"] for m in await store.history("r", 0, 100)] == [8, 9, 10, 11, 12]
        await store.touch("r", "alice", "c1")
        assert await store.online("r") == ["alice"]
        await asyncio.sleep(0.4)
        assert await store.online("r") == []  # a crashed node's users expire
        await store.ack("r", "a", 7)
        await store.ack("r", "a", 3)
        assert await store.cursor("r", "a") == 7
        await store.stop()

    asyncio.run(scenario())


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@needs_redis
def test_two_server_processes_end_to_end():
    env = {**os.environ, "REDIS_URL": REDIS_URL, "SECRET_KEY": "e" * 32,
           "KEY_PREFIX": "e2e" + uuid.uuid4().hex}
    ports = [free_port(), free_port()]
    servers = [subprocess.Popen([sys.executable, "-m", "uvicorn", "main:app", "--port", str(p),
                                 "--log-level", "error"], env={**env, "NODE_ID": f"n{p}"})
               for p in ports]
    try:
        urls = [f"http://127.0.0.1:{p}" for p in ports]
        for url in urls:
            for _ in range(150):
                try:
                    if httpx.get(url + "/api/ready", timeout=2).status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.2)
        tokens = {}
        for user in ("alice", "bob"):
            creds = {"user_id": user, "password": PASSWORD}
            httpx.post(urls[0] + "/api/auth/register", json=creds, timeout=10)
            tokens[user] = httpx.post(urls[1] + "/api/auth/token", json=creds,
                                      timeout=10).json()["access_token"]

        async def read_until(ws, kind):
            while True:
                frame = json.loads(await asyncio.wait_for(ws.recv(), 10))
                if frame["type"] == kind:
                    return frame

        async def scenario():
            async with websockets.connect(f"ws://127.0.0.1:{ports[0]}/ws/general") as a, \
                       websockets.connect(f"ws://127.0.0.1:{ports[1]}/ws/general") as b:
                for ws, user in ((a, "alice"), (b, "bob")):
                    await ws.send(json.dumps({"type": "auth", "token": tokens[user]}))
                    await read_until(ws, "auth_ok")
                await a.send(json.dumps({"type": "message", "text": "across", "message_id": "x"}))
                got = await read_until(b, "message")
                assert (got["text"], got["user_id"], got["seq"]) == ("across", "alice", 1)

        asyncio.run(scenario())
    finally:
        for server in servers:
            server.terminate()
            server.wait(timeout=10)
