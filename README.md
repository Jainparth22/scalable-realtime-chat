# Real-Time Chat

Multi-node WebSocket chat where Redis assigns message order and keeps history, and Pub/Sub only signals that something new exists. FastAPI, WebSockets, Redis.

## Design

```mermaid
sequenceDiagram
    participant A as Alice
    participant N1 as Node 1
    participant R as Redis
    participant N2 as Node 2
    participant B as Bob
    A->>N1: message (message_id)
    N1->>R: Lua: dedup, INCR seq, ZADD history, PUBLISH
    R-->>N1: message with seq
    N1-->>A: ack (seq)
    R-)N1: pub/sub signal
    R-)N2: pub/sub signal
    N2->>B: message, if seq = last + 1
    Note over N2,R: otherwise N2 reads the missing range from history
    B->>N2: ack (seq), stored as Bob's cursor
```

## Guarantees, precisely

| Property | What holds |
|---|---|
| Ordering | Per room, across nodes, by sequence number |
| Duplicates from sender retries | Same `message_id` is stored once, for 24 h |
| Delivery | A client that reconnects gets everything after its last acknowledged message, **while it is within the last 500 messages of the room**. Duplicates are possible; clients de-duplicate by `message_id` |
| Durability | As durable as Redis. The compose file enables AOF, whose default can lose about one second of writes on a crash |
| Not guaranteed | Delivery to a user who never returns, or beyond retention. There is no push notification |

Slow clients: each socket has a bounded send queue; overflowing it closes that socket (code 1013) and the client resumes on reconnect. If Redis is down, sends fail with `unavailable_retry`; nodes do not fall back to private memory, which would create two different histories.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --port 8003                                  # one node, memory
SECRET_KEY=<long random value> docker compose up --build       # two nodes + Redis
```

Open http://localhost:8003 (and :8013), sign in as two users.

## Protocol

HTTP: `POST /api/auth/register`, `/api/auth/token`; `GET|POST /api/rooms`; `GET /api/rooms/{id}/messages`, `/presence`; `GET /api/pubsub-status`, `/api/health`, `/api/ready`.

WebSocket `/ws/{room_id}`. The first frame must be `{"type":"auth","token":"…","after":<optional seq>}`.

| Client sends | Server sends |
|---|---|
| `message` `{message_id, text}` | `ack` `{message_id, seq, duplicate}` |
| `ack` `{seq}` | `message`, `history`, `gap` |
| `heartbeat` | `heartbeat_ack`, `presence`, `error` |

## Tests

```bash
pip install -r requirements-dev.txt
TEST_REDIS_URL=redis://127.0.0.1:6379/15 pytest -q -rs
```

16 tests: authentication, ordering, duplicates, offline and unacknowledged redelivery, slow-consumer disconnect, lost-signal repair, store outage, sequence uniqueness across two nodes, recovery after the Pub/Sub connections are killed, and two real server processes exchanging a message. Without Redis, the 4 Redis tests are skipped.

## Limitations

- One Redis; no Sentinel or Cluster. Redis Cluster would need hash tags for the script's keys.
- Every node subscribes to every room.
- Any signed-in user may join any room; there are no private rooms.
- One cursor per user per room, shared by that user's devices.
- Accounts are minimal: no password reset or login throttling.
- No load test: concurrent-connection capacity is unknown.
