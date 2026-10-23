# Changelog

## 3.0.0

### Fixed
- Offline buffering could never run.
- Sequence numbers, history, deduplication and presence were private to each node.
- Duplicate sends consumed sequence numbers.
- "Slow consumer detection" did not exist.
- Message text and user names were rendered as raw HTML.

### Changed (why)
- Redis now holds shared state; Pub/Sub is only a signal because it keeps nothing.
- The "transactional outbox" (an in-memory queue) is gone: storing and publishing happen in one Redis script.
- The in-memory fallback while Redis is configured but down was removed: it split rooms into diverging histories.
- WebSocket path is `/ws/{room_id}`; identity comes from a token sent in the first frame, not from the URL.

### Added
- Registration and tokens, resume and cursors, bounded send queues, rate and size limits, idle timeout, readiness, tests, compose cluster, CI.
