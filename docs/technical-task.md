# Highload Messenger — Technical Task (Feature Specification)

**Date:** 2026-07-16
**Goal:** Learning + Production-grade practice — find PostgreSQL's limit, then optimize
**Scale target:** 1M+ registered users, 50K RPS benchmark
**Related docs:** [System Design Spec](system-design-spec.md) · [DB Schema](../db-schema-design.md) · [Architecture Plan](architecture-plan.md)

The platform consists of **5 applications** sharing one infrastructure (PostgreSQL 16, PgBouncer, Kafka, EMQX, MinIO, Prometheus, Grafana).

---

## APP 1 — Chat API (Go monolith, DDD)

### 1. Authentication & Sessions

| # | Feature | Requirements |
|---|---------|--------------|
| 1.1 | Phone-based registration/login | `POST /auth/send-code` — accepts phone number, generates 6-digit OTP (mock provider: code returned in response in dev mode, logged in prod mode). Rate limit: 1 request/min per phone. |
| 1.2 | OTP verification | `POST /auth/verify` — validates code (hashed at rest, 5-min TTL, max 3 attempts). Creates user on first login (upsert by phone). |
| 1.3 | Token pair | Access token: JWT, 15 min, stateless (no DB hit on request). Refresh token: opaque, 90 days, hash stored in `sessions`. `POST /auth/refresh` rotates the pair. |
| 1.4 | Device sessions | Each login creates a session with device platform (ios/android/web/desktop), device name, app/OS version, IP. `GET /auth/sessions` lists active devices; `DELETE /auth/sessions/:id` terminates one (remote logout). |
| 1.5 | Logout | `POST /auth/logout` — revokes current session and its push tokens. |

**Acceptance:** concurrent registration with the same phone → exactly 1 user created, second request gets the same user (conflict test #8). Expired token mid-request → 401, no partial writes (test #12).

### 2. Users & Contacts

| # | Feature | Requirements |
|---|---------|--------------|
| 2.1 | Profile | Display name (required), unique optional username, bio, avatar (media file ref). `GET/PATCH /users/me`. |
| 2.2 | User lookup | `GET /users/:id`, search by username/phone: `GET /users/search?q=`. Respects privacy: `last_seen_at` visible per settings (v1: always visible). |
| 2.3 | Contacts | Add/remove contact, custom name per contact. `GET /contacts` returns contact list with online status. |
| 2.4 | Blocking | Block/unblock a user. Blocked user cannot: send private messages, see last seen, add to groups. |
| 2.5 | Presence | Online/offline via MQTT (`chat/user/{id}/presence`), `last_seen_at` persisted on disconnect. Not written to DB on every heartbeat. |

### 3. Chats (Private / Group / Supergroup / Channel)

| # | Feature | Requirements |
|---|---------|--------------|
| 3.1 | Private chat | Auto-created on first message between two users. Exactly one private chat per user pair. |
| 3.2 | Group | Up to `max_members` (default 200). All members can send by default; permissions configurable. |
| 3.3 | Supergroup | Up to 10 000 members. Adds: member permission overrides, slow mode (N seconds between messages per user), join requests, admin custom titles. |
| 3.4 | Channel | Broadcast: only owner/admins post, unlimited subscribers. Subscribers receive via MQTT fan-out (`chat/channel/{id}/feed`). |
| 3.5 | Chat management | Create, edit title/description/avatar, delete (soft). `GET /chats` — user's chat list sorted by `last_message_id`, includes unread count, last message preview, pin/mute state. |
| 3.6 | Roles | owner > admin > member > restricted > banned. Role changes logged in `chat_member_actions` (who promoted/demoted/banned whom, when). |
| 3.7 | Permissions | Chat-level defaults (`chat_default_permissions`) + per-member overrides (`chat_member_permissions`): send messages, send media, send polls, add members, pin messages, change info, invite via link. Enforcement server-side on every action. |

**Acceptance:** 100 users join concurrently → `max_members` never exceeded (test #2). Admin revokes a permission while user acts → action rejected (test #11). Group deleted while user sends → message rejected gracefully (test #10).

### 4. Invites & Join Requests

| # | Feature | Requirements |
|---|---------|--------------|
| 4.1 | Invite links | Multiple named links per chat, each with optional `max_uses`, `expires_at`, `requires_approval`. Revocable. |
| 4.2 | Join via link | Atomic use-count increment: `UPDATE ... WHERE use_count < max_uses RETURNING` — over-use impossible. |
| 4.3 | Direct add | Members with `can_add_members` add contacts directly. Logged in `chat_member_actions`. |
| 4.4 | Join requests | If `requires_approval`: request with optional message → pending list → admin approves/rejects. Approval = membership + action log in one transaction. |

**Acceptance:** invite with `max_uses=10`, 100 concurrent joins → exactly 10 succeed (test #7). Two admins add each other's users simultaneously → no deadlock, consistent lock ordering (test #4).

### 5. Messages

| # | Feature | Requirements |
|---|---------|--------------|
| 5.1 | Send | `POST /api/messages` with client-generated `client_message_id` (UUID) for idempotency. Server generates message id (UUIDv7). Response: `202 {message_id}`. Content types: text, photo, video, voice, audio, document, sticker, animation, contact, location, system. |
| 5.2 | Write path | API → Kafka `messages.created` (key = chat_id, acks=all) → batch consumer → `COPY` into partitioned `messages` (flush: 1000 rows or 100 ms). Real-time MQTT publish happens immediately after Kafka ack, not after DB write. |
| 5.3 | History | `GET /api/messages?chat_id&before&limit` — keyset pagination, max 100/page, single-partition query. Deleted messages excluded. |
| 5.4 | Reply | `reply_to_id` references any message in the same chat; response embeds reply preview. |
| 5.5 | Threads | Supergroup only: `thread_root_id` + `thread_reply_count` maintained; `GET /api/messages/thread/:rootId`. |
| 5.6 | Forward | Copies content to target chat with original metadata (from chat/sender/name, forwarded_at). Atomic. |
| 5.7 | Edit | Sender only, text messages, no time limit (v1). Sets `is_edited`, `edited_at`. Event `messages.edited` → MQTT notify. |
| 5.8 | Delete | Soft delete (`deleted_at`). Sender deletes own; admins delete any in groups/channels. Cleans pinned reference. Event `messages.deleted`. |
| 5.9 | Pinned messages | Pin/unpin (permission-gated), multiple pins with sort order, `GET /chats/:id/pins`. |
| 5.10 | System messages | Auto-generated: member joined/left, title changed, pinned — `content_type=system`. |

**Acceptance:** duplicate `client_message_id` → exactly 1 message stored (test #1). 1000 concurrent messages to one chat → `last_message_id` ends correct via Kafka ordering (test #5). Edit vs delete race → deterministic outcome, one wins (test #9). Batch with 1 invalid row → skip strategy, 999 stored (test #14).

### 6. Media & Files

| # | Feature | Requirements |
|---|---------|--------------|
| 6.1 | Upload | `POST /api/files` → MinIO (S3 API), returns `file_id`. Max 2 GB. Metadata: size, MIME, dimensions, duration. Upload happens **before** message send — no long transactions holding connections. |
| 6.2 | Deduplication | SHA-256 unique index — same file uploaded twice stores one object. |
| 6.3 | Attachments | Up to 10 per message (album), each with type, caption, sort order. |
| 6.4 | Thumbnails | Generated for photo/video on upload, stored alongside. |
| 6.5 | Download | Pre-signed MinIO URLs, permission-checked (must be chat member). |

### 7. Read Receipts & Unread Counts

| # | Feature | Requirements |
|---|---------|--------------|
| 7.1 | Mark read | `POST /api/chats/:id/read {message_id}` — UPSERT cursor with monotonic guard (an older cursor can never overwrite a newer one). |
| 7.2 | Unread count | Derived: messages after cursor, excluding deleted and own. Returned in chat list. |
| 7.3 | Read events | `messages.read` Kafka event → MQTT notify sender (double-check marks in private chats). |

**Acceptance:** 500 users mark read simultaneously → no lost updates (test #6).

### 8. Notifications & Push

| # | Feature | Requirements |
|---|---------|--------------|
| 8.1 | Per-chat settings | all / mentions_only / muted, `mute_until`, sound, preview on/off. |
| 8.2 | Push pipeline | Offline recipient (no active MQTT session) → row in `push_notifications` queue → worker sends via FCM/APNs **mock** → marks sent/failed with reason. |
| 8.3 | Push types | new_message, mention, reply, invite, join_request, added_to_chat, removed_from_chat. |
| 8.4 | Token management | Push token per session; deactivated on logout/expiry. |

### 9. Search

| # | Feature | Requirements |
|---|---------|--------------|
| 9.1 | Message search | Full-text (`GIN`, simple config) within a chat and globally across user's chats. `GET /api/search?q=&chat_id=`. |
| 9.2 | Ranking | Recency-ordered (v1); relevance ranking is out of scope. |

### 10. Real-time (MQTT via EMQX)

| # | Feature | Requirements |
|---|---------|--------------|
| 10.1 | Topics | `chat/user/{id}/inbox`, `chat/group/{id}/messages`, `chat/channel/{id}/feed`, `chat/user/{id}/presence`, `chat/user/{id}/typing`. |
| 10.2 | ACL | EMQX auth hook → Chat API: users may subscribe only to their own topics and member chats' topics. |
| 10.3 | Typing indicators | Ephemeral, MQTT-only, never persisted. Auto-expire client-side (5 s). |
| 10.4 | Delivery QoS | QoS 1 (at-least-once); client dedup by message id. |

### 11. Cross-cutting (API-wide)

- **Rate limiting:** per-user token bucket (e.g. 30 msg/s), per-IP for auth endpoints; slow mode enforced server-side.
- **Validation:** all input validated at the interface layer; errors follow one envelope: `{error: {code, message, details}}`.
- **Graceful degradation:** Kafka down → 503 on writes, reads still work; pool exhausted → fast 503, never hang (test #15); context timeout 2 s on DB calls.
- **Observability:** Prometheus metrics endpoint, structured logs (JSON), pprof enabled.

---

## APP 2 — Load Tester (Go)

| # | Feature | Requirements |
|---|---------|--------------|
| L1 | Data generation | gofakeit: users, chats (all 4 types), messages, media metadata. Seedable for reproducibility. |
| L2 | Load profiles | Pure write (target 50K RPS), pure read, mixed 70/30, burst (100K messages in 5 s), read-under-write-load. Open-loop model (avoids coordinated omission). |
| L3 | Protocols | HTTP (API endpoints) + MQTT (N simulated clients: connect, subscribe, measure delivery latency). |
| L4 | Conflict scenarios | All 15 race-condition scenarios from spec §5.4 as automated pass/fail tests with root-cause output. |
| L5 | Tracking | Per-request: success/fail, latency, error class (timeout / pool exhausted / deadlock / 4xx / 5xx). Atomic counters, HDR histogram for P50/P95/P99. |
| L6 | Analysis | Report generator: throughput, latency percentiles, error breakdown, bottleneck hints, scenario comparison. |
| L7 | Output | Real-time terminal dashboard + CSV + JSON export (consumed by Dashboard UI). |
| L8 | Scenario config | YAML-driven: duration, RPS ramp, mix ratios, target endpoints. |

**Acceptance:** a full benchmark run produces a JSON report with all metrics; every conflict scenario yields deterministic pass/fail.

---

## APP 3 — System Monitor (Go)

| # | Feature | Requirements |
|---|---------|--------------|
| M1 | PostgreSQL metrics | Connections (active/idle/waiting), running queries + duration, slow queries (>100 ms), per-partition size/rows/balance, dead tuples & last vacuum, index usage, locks & deadlocks, WAL size/flush rate, cache hit ratio, disk I/O. |
| M2 | Kafka metrics | Consumer lag per partition, partition balance, throughput per topic (msg/s, bytes/s), producer ack latency. |
| M3 | MQTT metrics | Connected clients, pub/sub message rate, subscription count, connect/disconnect rate. |
| M4 | Exposure | Prometheus format on `/metrics`; scrape interval 5 s; Grafana dashboards provisioned as code. |

---

## APP 4 — Dashboard UI (React)

Two pages, real-time (poll or SSE from Monitor + Load Tester JSON):

| Page | Panels |
|------|--------|
| **Benchmark** | RPS line chart (write/read/mixed) · latency heatmap P50/P95/P99 · error rate + type breakdown · throughput MB/s · scenario comparison table · failure analysis pie · goroutine/memory (pprof) · scenario history · bottleneck list (severity-sorted) · conflict test results (pass/fail + root cause) |
| **Database** | Connection gauge · running queries table · slow query log + EXPLAIN · 64-partition stats (size/rows/balance) · table sizes + dead tuples + vacuum · index usage · lock monitor · WAL stats · cache hit ratio gauge (<99% = warning) · disk I/O |

---

## APP 5 — Web Client (React)

Minimal chat UI for demo and manual testing:

| # | Feature |
|---|---------|
| W1 | Login/register via phone + OTP (dev code shown) |
| W2 | Chat list with unread badges, last message, real-time reorder |
| W3 | Chat view: history (infinite scroll up), send text, reply, edit, delete own |
| W4 | Group/channel creation, invite link join |
| W5 | MQTT over WebSocket: live messages, typing indicator, presence dots |
| W6 | Media: image upload + inline preview |

---

## Non-Functional Requirements

| Category | Requirement |
|----------|-------------|
| Throughput | Sustain 50K RPS mixed (70/30) in benchmark; find and document the actual PG ceiling |
| Latency | Send P99 < 50 ms (API ack); E2E delivery P99 < 200 ms; read P99 < 20 ms |
| Durability | No message loss after Kafka ack (acks=all; consumer commits offsets only after COPY succeeds) |
| Consistency | All 15 conflict tests pass; idempotent sends; monotonic read cursors |
| Availability | Single-node infra (learning setup); graceful degradation per component (see Architecture Plan §6) |
| Security | OTP hashed, tokens hashed, JWT short-lived, server-side permission checks on every action, MQTT ACL, rate limits |
| Observability | All SLIs from Architecture Plan §7 exposed; Kafka consumer lag alerting |
| Data | UUID keys (v7 for messages), no JSONB, 18 tables, 64 hash partitions, soft deletes |

## Out of Scope (v1)

End-to-end encryption · voice/video calls · bots API · stickers store · message reactions · polls implementation (schema permission only) · multi-datacenter replication · account deletion/GDPR flows · real FCM/APNs integration (mock only).

## Delivery Phases

1. **Infra + migrations** — compose up healthy, 18 tables + 64 partitions
2. **Chat API** — all features above, integration-tested, E2E message flow
3. **Load Tester** — benchmark + 15 conflict tests green
4. **System Monitor** — all metrics in Prometheus/Grafana
5. **Dashboard UI + Web Client** — live dashboards, working chat demo
