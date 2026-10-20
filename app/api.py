import asyncio
import hashlib
import hmac
import logging
import os
import re
import secrets
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import jwt
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .hub import Connection, Hub
from .store import MemoryStore, RedisStore, StoreUnavailable

log = logging.getLogger("chat.api")
ROOM = re.compile(r"[a-z0-9-]{1,40}")
DEFAULT_ROOMS = ("general", "backend-hld", "system-design")


def _secret() -> str:
    value = os.getenv("SECRET_KEY", "")
    if value:
        return value
    log.warning("SECRET_KEY not set: random per process, so nodes will reject each other's tokens")
    return secrets.token_hex(32)


@dataclass
class Settings:
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", ""))
    secret_key: str = field(default_factory=_secret)
    node_id: str = field(default_factory=lambda: os.getenv("NODE_ID", f"node_{uuid.uuid4().hex[:6]}"))
    retention: int = field(default_factory=lambda: int(os.getenv("HISTORY_RETENTION", "500")))
    idle_timeout: float = field(default_factory=lambda: float(os.getenv("IDLE_TIMEOUT_SECONDS", "45")))
    queue_size: int = field(default_factory=lambda: int(os.getenv("SEND_QUEUE_SIZE", "100")))
    messages_per_second: float = field(default_factory=lambda: float(os.getenv("MESSAGES_PER_SECOND", "5")))
    key_prefix: str = field(default_factory=lambda: os.getenv("KEY_PREFIX", "chat"))


class Credentials(BaseModel):
    user_id: str = Field(min_length=2, max_length=32, pattern=r"^[A-Za-z0-9_.-]+$")
    password: str = Field(min_length=8, max_length=128)


class CreateRoomReq(BaseModel):
    name: str = Field(min_length=1, max_length=40)


def password_record(password: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    return salt.hex() + ":" + hashlib.scrypt(password.encode(), salt=salt, n=2 ** 14, r=8, p=1).hex()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    if settings.redis_url:
        store = RedisStore(settings.redis_url, settings.retention, settings.idle_timeout,
                           settings.key_prefix)
    else:
        store = MemoryStore(settings.retention, settings.idle_timeout)
    hub = Hub(store, settings.retention)
    bearer = HTTPBearer(auto_error=False)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await store.start(hub.on_event, hub.resync)
        try:
            for room in DEFAULT_ROOMS:
                await store.add_room(room)
        except StoreUnavailable:
            log.warning("store unavailable at startup")
        yield
        await store.stop()

    app = FastAPI(title="Chat Application", version="3.0.0", lifespan=lifespan)
    app.state.store, app.state.hub, app.state.settings = store, hub, settings

    @app.exception_handler(StoreUnavailable)
    async def unavailable(_: Request, __: StoreUnavailable):
        return JSONResponse({"detail": "message store unavailable, retry"}, status_code=503)

    def verify(token: str) -> str:
        return jwt.decode(token, settings.secret_key, algorithms=["HS256"],
                          options={"require": ["sub", "exp"]})["sub"]

    def require_user(creds: HTTPAuthorizationCredentials = Depends(bearer)) -> str:
        try:
            return verify(creds.credentials if creds else "")
        except jwt.PyJWTError:
            raise HTTPException(401, "invalid or missing token")

    async def require_room(room_id: str) -> str:
        if room_id not in await store.rooms():
            raise HTTPException(404, "room not found")
        return room_id

    @app.post("/api/auth/register", status_code=201)
    async def register(req: Credentials):
        record = await asyncio.to_thread(password_record, req.password)
        if not await store.create_user(req.user_id, record):
            raise HTTPException(409, "user already exists")
        return {"user_id": req.user_id}

    @app.post("/api/auth/token")
    async def token(req: Credentials):
        record = await store.user(req.user_id)
        salt = bytes.fromhex(record.split(":")[0]) if record else b"\0" * 16
        candidate = await asyncio.to_thread(password_record, req.password, salt)
        if not record or not hmac.compare_digest(candidate, record):
            raise HTTPException(401, "wrong user or password")
        access = jwt.encode({"sub": req.user_id, "exp": int(time.time()) + 86400},
                            settings.secret_key, algorithm="HS256")
        return {"access_token": access, "token_type": "bearer"}

    @app.get("/api/rooms")
    async def list_rooms():
        return [{"id": r, "name": f"#{r}", "online": len(await store.online(r)),
                 "messages": await store.head(r)} for r in await store.rooms()]

    @app.post("/api/rooms")
    async def create_room(req: CreateRoomReq, _: str = Depends(require_user)):
        room = req.name.strip().lower().replace(" ", "-")
        if not ROOM.fullmatch(room):
            raise HTTPException(422, "room names use letters, digits and hyphens")
        if not await store.add_room(room):
            raise HTTPException(400, "Room already exists")
        return {"id": room, "name": f"#{room}"}

    @app.get("/api/rooms/{room_id}/messages")
    async def messages(room_id: str = Depends(require_room), after_seq: int = 0,
                       limit: int = 50, _: str = Depends(require_user)):
        return {"messages": await store.history(room_id, after_seq, max(1, min(limit, 200))),
                "seq_head": await store.head(room_id)}

    @app.get("/api/rooms/{room_id}/presence")
    async def presence(room_id: str = Depends(require_room)):
        return {"online": await store.online(room_id),
                "ws_connected_here": sorted(c.user for c in hub.rooms.get(room_id, ())),
                "slow_consumer_disconnects": hub.slow_disconnects}

    @app.get("/api/pubsub-status")
    async def pubsub_status():
        return {"node_id": settings.node_id, "mode": store.name,
                "redis_connected": store.name == "redis" and store.connected,
                "gaps_repaired": hub.gaps_repaired,
                "slow_consumer_disconnects": hub.slow_disconnects}

    @app.get("/api/health")
    async def health():
        return {"status": "ok", "project": "Chat Application", "node_id": settings.node_id}

    @app.get("/api/ready")
    async def ready():
        if not store.connected:
            raise HTTPException(503, "redis subscription is down")
        return {"status": "ready"}

    async def announce(room: str, user: str, event: str) -> None:
        await store.publish({"type": "presence", "room_id": room, "event": event,
                             "user_id": user, "online_users": await store.online(room)})

    @app.websocket("/ws/{room_id}")
    async def ws_endpoint(ws: WebSocket, room_id: str):
        await ws.accept()
        # First frame authenticates, which keeps the token out of URLs and access logs.
        try:
            hello = await asyncio.wait_for(ws.receive_json(), 5)
            if hello.get("type") != "auth":
                raise ValueError("auth frame expected")
            user = verify(str(hello.get("token", "")))
            after = hello.get("after")
            if after is not None and (not isinstance(after, int) or after < 0):
                raise ValueError("after must be a sequence number")
        except WebSocketDisconnect:
            return
        except Exception:
            await ws.close(code=4001, reason="authentication failed")
            return
        conn = None
        try:
            if room_id not in await store.rooms():
                await ws.close(code=4004, reason="room not found")
                return
            conn = Connection(ws, room_id, user, settings.queue_size)
            async with conn.lock:  # live messages wait until the replay is queued
                hub.add(conn)
                if after is None:
                    after = await store.cursor(room_id, user)
                if after is None:
                    after = max(0, await store.head(room_id) - 20)
                conn.last_seq = after
                conn.offer({"type": "auth_ok", "user_id": user, "resume_after": after,
                            "node_id": settings.node_id})
                await hub.replay(conn)
            await store.touch(room_id, user, conn.id)
            await announce(room_id, user, "join")
            await serve(ws, conn)
        except WebSocketDisconnect:
            pass
        except StoreUnavailable:
            await ws.close(code=1013, reason="store unavailable")
        except (asyncio.TimeoutError, RuntimeError, ValueError, KeyError):
            # idle, closed by the writer, or sent something that is not JSON text
            try:
                await ws.close(code=1008)
            except Exception:
                pass
        finally:
            if conn:
                hub.remove(conn)
                try:
                    await store.leave(room_id, user, conn.id)
                    await announce(room_id, user, "leave")
                except StoreUnavailable:
                    pass  # presence expires by itself

    async def serve(ws: WebSocket, conn: Connection) -> None:
        rate, tokens, last = settings.messages_per_second, settings.messages_per_second * 2, time.monotonic()
        while True:
            data = await asyncio.wait_for(ws.receive_json(), settings.idle_timeout)
            kind = data.get("type") if isinstance(data, dict) else None
            try:
                if kind == "heartbeat":
                    await store.touch(conn.room, conn.user, conn.id)
                    conn.offer({"type": "heartbeat_ack"})
                elif kind == "ack" and isinstance(data.get("seq"), int):
                    # never beyond what this connection was actually given
                    await store.ack(conn.room, conn.user, max(0, min(data["seq"], conn.last_seq)))
                elif kind == "message":
                    message_id, text = data.get("message_id"), data.get("text")
                    if (not isinstance(message_id, str) or not 1 <= len(message_id) <= 64
                            or not isinstance(text, str) or not 1 <= len(text) <= 2000):
                        conn.offer({"type": "error", "reason": "invalid_message"})
                        continue
                    now = time.monotonic()
                    tokens, last = min(rate * 2, tokens + (now - last) * rate), now
                    if tokens < 1:
                        conn.offer({"type": "error", "reason": "rate_limited",
                                    "message_id": message_id})
                        continue
                    tokens -= 1
                    saved, duplicate = await store.append(conn.room, conn.user, message_id, text)
                    conn.offer({"type": "ack", "message_id": message_id, "seq": saved["seq"],
                                "duplicate": duplicate, "node_id": settings.node_id})
                else:
                    conn.offer({"type": "error", "reason": "unknown_type"})
            except StoreUnavailable:
                # Not saved (or unknown). Resending the same message_id is safe.
                conn.offer({"type": "error", "reason": "unavailable_retry",
                            "message_id": data.get("message_id")})

    app.mount("/", StaticFiles(directory="static", html=True), name="static")
    return app
