# Highload Messenger — Architecture Plan (Learning Document)

**Date:** 2026-07-16
**Goal:** Understand the system fully before writing code — learn *why* each architectural decision was made
**Basis:** [system-design-spec.md](system-design-spec.md) and [db-schema-design.md](../db-schema-design.md)

This document does not repeat the spec — it *deepens* it: justifies with numbers, compares alternatives, analyzes failure modes, and gives a learning order.

---

## 1. Capacity Estimation — Justifying with Numbers

Every high-load design starts with a back-of-the-envelope estimate. What does 50K RPS mean?

### 1.1 Load distribution (mixed 70/30)

| Metric | Calculation | Result |
|---|---|---|
| Read RPS | 50K × 0.7 | **35K read/s** |
| Write RPS | 50K × 0.3 | **15K write/s** |
| Peak/avg ratio | Typically 5–10x | Daily average ~2–3K write/s |

### 1.2 Message size

One `messages` row (heavier because of many UUIDs):

| Part | Size |
|---|---|
| Tuple header (PG) | 23 B |
| id + chat_id + sender_id (3 × UUID) | 48 B |
| reply/thread/forward UUIDs (often NULL) | ~0–80 B |
| text_content (average) | ~100 B |
| timestamps + flags | ~30 B |
| **Total (average)** | **~250–350 B** |

### 1.3 Derived load

| Metric | Calculation | Result |
|---|---|---|
| Heap write (peak) | 15K/s × 300 B | ~4.5 MB/s |
| WAL amplification | ×2–3 (indexes, full-page writes) | **~10–15 MB/s WAL** |
| Daily volume (avg 3K w/s) | 3K × 86,400 × 300 B | **~78 GB/day** (without indexes) |
| Split across 64 partitions | 78 GB / 64 | ~1.2 GB/day/partition |
| Kafka throughput | 15K msg/s × ~500 B (with envelope) | ~7.5 MB/s — trivial for Kafka |
| EMQX fan-out | 15K msg × avg 5 recipients | 75K MQTT publishes/s |

**Conclusion:** the bottleneck is neither Kafka nor EMQX — it is the **PostgreSQL write path and disk I/O**. So the whole design is built to protect PG (batch COPY, PgBouncer, async updates). This is also the learning goal of the project: *find PG's limit*.

### 1.4 Connection math

- 50K RPS, each request averaging 5 ms of DB time → ~250 concurrent queries at any instant.
- In PG each connection = a separate process (~5–10 MB). 1000 direct connections = context switching and lock manager degradation.
- **Solution:** PgBouncer *transaction pooling* — thousands of client connections → 100 server connections. `max_connections=200` is enough.
- Batch-COPY consumers may bypass the pool and connect directly to PG (a few long-lived 4–8 connections).

---

## 2. Architectural Decisions — Why This Way?

### 2.1 Why Kafka + batch COPY, not sync INSERT?

This is the single most important decision in the design. Compare:

| Approach | Throughput | Latency | Durability | Complexity |
|---|---|---|---|---|
| Sync INSERT (per request) | ~5–10K/s (fsync per commit) | Low (~5 ms) | Strong | Simple |
| Sync batch INSERT (multi-VALUES) | ~30K/s | Medium | Strong | Medium |
| **Kafka → batch COPY** | **100K+/s** | Higher for write (~100 ms to DB) | Strong in Kafka, eventual in PG | High |

Key insight: **we move durability from PG to Kafka**. Once a message is written to Kafka with `acks=all`, it is not lost — even if it takes 100 ms to reach PG. This is a standard pattern in Telegram-like systems: log-first, DB-second.

The cost: we lose the **read-your-writes** guarantee — if a user sends a message and immediately requests history, it may not be in the DB yet. Solution: the client shows its own message with an optimistic UI (the server returns `202 Accepted` + message_id), while MQTT delivery is dispatched right after the Kafka produce.

### 2.2 Why MQTT (EMQX), not our own WebSocket server?

| Criterion | Our own WS server | EMQX |
|---|---|---|
| 1M connections | Epoll tuning, do it ourselves | Out of the box (Erlang/OTP) |
| Fan-out (100K subscribers to a channel) | We write routing | Topic tree — optimized |
| QoS / offline queue | Ourselves | QoS 1 + session persistence |
| Backpressure | Ourselves | At the broker level |
| Learning value | WS internals | Broker semantics, pub/sub design |

Moving connection state (who is online, on which node) out of the app and into the broker makes the Chat API **stateless**, which makes horizontal scaling easy. This is the classic "stateless service + stateful infra" principle.

### 2.3 Why HASH partitioning (not RANGE)?

As stated in the docs, with deeper analysis:

- **Main query pattern:** `WHERE chat_id = X ORDER BY id DESC LIMIT 50` — chat history. With HASH(chat_id) this is **always 1 partition** → partition pruning works.
- With RANGE(created_at): a history query touches *all* partitions (a chat can live for 3 years), but dropping old data would be easy.
- Trade-off: HASH makes **retention hard** — deleting old messages requires `DELETE` (not partition DROP). In a messenger, messages are usually not deleted, so this is acceptable.
- The number 64: a power of two (easy to split into 128 later), light for the planner (planning time grows noticeably beyond ~1000 partitions), and each partition stays at a manageable ~1.2 GB/day for several years.

**Learning question:** why not composite partitioning (HASH by chat_id + sub-RANGE by time)? — Answer: PG supports sub-partitioning, but 64×N partitions add planner overhead; the project goal is to *find* the limit, not premature optimization.

### 2.4 Why UUID (not BIGSERIAL)? And its cost

Advantages: application-side generation (no DB round-trip, convenient for batching), shard-ready (globally unique), no business data leaks from the ID.

**The cost (important to know):**
- 16 B vs 8 B — the index is ~2x larger.
- `gen_random_uuid()` (v4) is **random** → unordered inserts into a B-tree index → page splits, poor cache locality, more WAL.
- **Improvement opportunity:** UUIDv7 (time-ordered) — built into PG 18; in PG 16 we generate it application-side. Inserts land on the "right edge" of the index — performance close to BIGSERIAL while keeping UUID advantages. `ORDER BY id` ≈ `ORDER BY created_at`, which also simplifies pagination.
- **Benchmark idea (for the Load Tester):** compare UUIDv4 vs UUIDv7 insert throughput — a great experiment for a learning project.

### 2.5 Why no JSONB?

A docs requirement. Justification: JSONB is convenient for schema-less spots, but (1) parse/detoast overhead on every query, (2) no statistics → the planner mis-estimates, (3) no column-level constraints. At 50K RPS every byte and CPU cycle counts. A dedicated column = correct type, correct index, correct statistics.

### 2.6 Monolith → Microservices: why start with a monolith?

- 5 domain modules in one binary = one deploy, one transaction boundary, no network hops.
- DDD boundaries (domain/application/infrastructure/interfaces) give **logical** separation — **physical** separation (microservices) only when needed.
- Triggers to move to microservices: (a) modules require different scaling (e.g. channel fan-out separately), (b) deploy cycles collide, (c) the team grows. In a one-person learning project none of these exist.

---

## 3. Data Flow — 3 Main Paths

### 3.1 Write path (sending a message)

```
Client ──HTTP POST /api/messages (with client_message_id)──►
Chat API:
  1. JWT validate (session cache)
  2. Permission check (chat_members — PG read or cache)
  3. message_id = UUIDv7 generate
  4. Kafka produce: topic=messages.created, key=chat_id, acks=all
  5. EMQX publish: chat/{type}/{id}/... (real-time delivery)
  6. HTTP 202 {message_id}
                                   ── at this point it's "sent" for the user ──
Kafka Consumer (separate goroutine pool):
  7. Poll batch → ring buffer
  8. Flush trigger: 1000 msg OR 100 ms
  9. COPY messages_pXX FROM STDIN (binary format)
  10. Within the batch: update chats.last_message_id (dedup by chat_id)
  11. Kafka offset commit ← AFTER COPY succeeds (at-least-once)
```

**Key subtleties:**
- **Kafka key = chat_id** → all messages of one chat go to one Kafka partition, so **order is preserved**.
- **Offset commit after COPY** → if the consumer crashes the message is not lost, it is re-read (at-least-once). Against duplicates, a `client_message_id` unique index protects (idempotency, §5.1).
- **Delivery (step 5) does not wait for the DB write** — for latency. Trade-off: if the PG write fails, the recipient has seen the message but it is not in history. Such cases must be alerted on in monitoring (consumer error rate).

### 3.2 Read path (history)

```
GET /api/messages?chat_id=X&before=<uuid>&limit=50
  → PgBouncer → PG:
    SELECT ... FROM messages
    WHERE chat_id = $1 AND id < $2 AND deleted_at IS NULL
    ORDER BY id DESC LIMIT 50;
  → 1 partition, idx_messages_not_deleted (chat_id, id) — near index-only scan
```

- **Keyset pagination** (`id < $2`), not OFFSET — with OFFSET N, PG still reads N rows. With UUIDv7 `id` is time-ordered, so this works correctly.
- Unread count — `read_receipts` cursor + count. In large chats count is expensive → later optimization: approximate count or denormalization (a learning experiment).

### 3.3 Delivery path (real-time)

```
EMQX topics (spec 2.3):
  chat/user/{userID}/inbox      ← private: API publishes to both user topics
  chat/group/{groupID}/messages ← group: clients subscribe to their group topics
  chat/channel/{channelID}/feed ← channel: fan-out is EMQX's job (1 publish → N subscribers)
```

- **ACL is important:** EMQX auth hook → Chat API endpoint — a user can subscribe only to their own topics and member-chat topics. Without it, any user could listen to any chat.
- Presence/typing — **MQTT only**, not written to DB (ephemeral data should not be persisted — also a principle).
- Offline user → MQTT does not reach → push notification path: the consumer writes to the `push_notifications` queue → the push worker sends to FCM/APNs (mock).

---

## 4. Schema Corrections (differences from the spec)

The conflict tests (spec §5.4) reveal two gaps in the schema:

### 4.1 Idempotency — `client_message_id`

For test #1 (double send → 1 message):

```sql
ALTER TABLE messages ADD COLUMN client_message_id UUID;
CREATE UNIQUE INDEX idx_messages_client_dedup
    ON messages (chat_id, sender_id, client_message_id)
    WHERE client_message_id IS NOT NULL;
```

The client assigns a UUID to each message; on retry the same UUID is re-sent. If a duplicate arrives in a COPY batch — the batch fails → fallback: rewrite the batch with `INSERT ... ON CONFLICT DO NOTHING` (this also answers spec test #14 "batch partial fail" strategy: **skip, not rollback**).

### 4.2 OTP storage — `auth_otp_codes`

For the auth flow (phone + OTP mock):

```sql
CREATE TABLE auth_otp_codes (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    phone       VARCHAR(20) NOT NULL,
    code_hash   BYTEA       NOT NULL,          -- code not stored in cleartext
    attempts    SMALLINT    NOT NULL DEFAULT 0, -- brute-force protection (max 3)
    expires_at  TIMESTAMPTZ NOT NULL,           -- 5 minutes
    used_at     TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_otp_phone ON auth_otp_codes (phone, created_at DESC);
```

Auth flow: `POST /auth/send-code` (rate limit: 1/min/phone) → in dev the code is in the log/response → `POST /auth/verify` → user upsert + session creation → **access JWT (15 min, stateless)** + **refresh token (sessions.auth_token_hash, 90 days)**. Because the JWT is stateless, no DB hit per request — mandatory at 50K RPS.

> **Note:** The actual reference implementation ([Backend-Claude](codebase-review.md)) uses classic `register` / `login` instead of phone + OTP. This section documents the OTP-based design that the plan originally called for.

---

## 5. Consistency and Transactions — Analysis of Conflict Scenarios

The 15 scenarios in spec §5.4 are the learning core of the project. The *mechanism* of the most important 10 (the rest — #3, 10, 11 are the transactional reading of permission checks, #13 cross-partition transactions work automatically in PG, and #14 is covered in §4.1):

| # | Scenario | Mechanism | What it teaches |
|---|---|---|---|
| 1 | Double send | Unique index (§4.1) — the DB is the last line of defense | Idempotency must always exist at the storage level |
| 2 | Concurrent join (max_members) | Not `SELECT count(*) ... FOR UPDATE` — an **advisory lock** or `chats` row lock + count. Row lock is simpler | Check-then-act race — does not work under READ COMMITTED without a lock |
| 4 | Deadlock provoke | Lock ordering: always lock the two users in UUID-sorted order | Prefer eliminating deadlock via *ordering*, not retry |
| 5 | last_message_id race | Kafka partition ordering (key=chat_id) → the consumer writes the last one in the batch | Move serialization from a lock to a queue |
| 6 | Read receipt storm | `INSERT ... ON CONFLICT (user_id, chat_id) DO UPDATE ... WHERE excluded.updated_at > read_receipts.updated_at` | UPSERT + monotonic guard — an old update cannot overwrite a newer one |
| 7 | Invite overuse | `UPDATE chat_invites SET use_count = use_count + 1 WHERE id=$1 AND (max_uses IS NULL OR use_count < max_uses) RETURNING *` — atomic conditional update, better than `SELECT FOR UPDATE` (1 round-trip) | Atomic UPDATE > SELECT FOR UPDATE > app-level check |
| 8 | Double registration | `users.phone_number UNIQUE` + `ON CONFLICT` | Storage-level protection again |
| 9 | Edit + Delete race | Both go to Kafka as events (key=chat_id) → applied in order; DB `WHERE deleted_at IS NULL` guard | Last-writer-wins vs guard semantics |
| 12 | Session expire | JWT exp check — at the start of the request, before opening a transaction | Fail-fast: a cheap check before an expensive resource |
| 15 | Pool exhaust | PgBouncer queue + app-side context timeout (e.g. 2 s) → 503 | Graceful degradation, not a hang |

**General principle (the main lesson from this table):** there is a hierarchy for resolving races, preferred top to bottom:
1. **Storage constraint** (unique index, CHECK) — never lies
2. **Atomic conditional update** (`UPDATE ... WHERE ... RETURNING`) — 1 round-trip, short lock
3. **Queue serialization** (Kafka key) — no lock at all
4. **Explicit lock** (`FOR UPDATE`, advisory) — last resort
5. App-level check-then-act — **never used alone**

---

## 6. Failure Modes — What Can Break and What Happens

| Component down | Impact | Behavior | Learning |
|---|---|---|---|
| **Kafka** | New messages not accepted | API returns 503 (produce timeout ~2s). Read path keeps working | Bulkhead: write and read paths are independent |
| **PG** | Reads fail, writes accumulate in Kafka | Consumer retry + backoff; Kafka retention (24h+) acts as a buffer — everything is written once PG recovers | Queue = damper. Recovery is automatic |
| **EMQX** | Real-time delivery stops | Messages still written to DB; on reconnect the client syncs from history | Delivery is best-effort, storage is the source of truth |
| **Consumer lag grew** | Messages visible in MQTT, late in history | Monitoring alert (lag > N); scale consumers (Kafka partition count = max parallelism) | Lag is one of the most important SLIs |
| **PgBouncer** | All DB access stops | SPOF! In prod, need 2x PgBouncer + LB; in the learning setup 1 is acceptable | Learn to count SPOFs |
| **Disk full (WAL)** | PG stops writing | Monitoring: WAL size, disk %; checkpoint tuning | The burst test (§5.3) provokes exactly this |

**Backpressure chain:** Client → API (rate limit) → Kafka (retention buffer) → Consumer (poll stops when the ring buffer is full) → PG. At each link, excess load does *not* propagate downstream — this is the skeleton of high-load design.

---

## 7. Observability — What We Measure

SLIs (Service Level Indicators) — the most important from spec §6:

| SLI | Target (initial) | Why |
|---|---|---|
| Message send latency P99 (API → 202) | < 50 ms | The main user-perceived metric |
| End-to-end delivery P99 (send → MQTT receive) | < 200 ms | Real-time-ness |
| Kafka consumer lag | < 10K msg | Delay reaching the DB |
| PG cache hit ratio | > 99% | Does the working set fit in RAM |
| Error rate | < 0.1% | Overall health |
| p99 read query | < 20 ms | Are the indexes working |

The Load Tester results + System Monitor metrics must be shown **side by side** on the Dashboard — the "I sent 50K RPS → what happened in PG" correlation is the main learning value of the project.

---

## 8. Scaling Ladder — What to Do When We Hit PG's Limit

The project goal is to find the limit. The ladder after finding it (each rung is its own learning topic):

1. **Vertical + tuning** — `shared_buffers`, `max_wal_size`, `checkpoint_completion_target`, `synchronous_commit=off` (trade-off!), WAL on a separate disk
2. **Read replicas** — 70% of reads to a replica; learn to live with replication lag (read-your-writes problem returns)
3. **Caching layer** — Redis: chat list, unread counts, hot chat history (cache invalidation from Kafka events)
4. **Sharding** — 64 hash partitions are already "virtual shards" — moving them to N physical PGs by chat_id is a natural continuation (Citus or application-level routing)
5. **Microservices** — per spec §10, the DDD modules are ready

This order matters: each step is ~10x more expensive than the previous (in operational complexity). Real systems often stop at step 2–3.

---

## 9. Build Phases (when code is eventually written)

| Phase | What | Done criteria | Learning focus |
|---|---|---|---|
| 1 | Infra + 11 migrations | `docker compose up` → healthy; 18 tables + 64 partitions | Docker Compose, PG partitioning, PgBouncer config |
| 2 | Chat API (auth → messages → MQTT → media) | E2E message flow + integration tests | Go DDD, pgx COPY, Kafka consumer, JWT |
| 3 | Load Tester | 50K RPS benchmark + 15 conflict-test report | Load generation, latency measurement (coordinated omission!), race tests |
| 4 | System Monitor | PG/Kafka/MQTT metrics in Prometheus | pg_stat_*, JMX/Kafka API, observability |
| 5 | Dashboard + Web Client | Real-time dashboard + working chat UI | React, MQTT over WebSocket |

The tech-stack decision (Go libraries) is made at the start of phase 2. Default recommendation: **chi + pgx/v5 + franz-go + paho** (minimal dependencies, COPY support, fastest Kafka client). *(The reference implementation chose Fiber + pgx + segmentio/kafka-go — see [codebase review](codebase-review.md).)*

---

## 10. Open Questions (for future sessions)

1. Go HTTP framework choice (chi vs fiber) — in phase 2
2. Message retention policy — never deleted? (DELETE is expensive under HASH partitioning)
3. Full-text search — a GIN index is expensive at 50K write/s (index update per insert). Is a separate search service (e.g. async indexing) needed? The benchmark will show
4. `synchronous_commit=off` experiment — how much throughput does it give, how much durability do we lose
5. UUIDv4 vs UUIDv7 benchmark result

---

## 11. Key Learning Resources by Topic

| Topic | What to learn |
|---|---|
| PG partitioning | Partition pruning, checking with `EXPLAIN`, planner limits |
| COPY protocol | Why it's 10x faster than INSERT (no parse, WAL batching, no triggers) |
| PgBouncer | Session vs transaction vs statement pooling; the prepared-statements problem (in transaction mode) |
| Kafka | Partition/key semantics, at-least-once vs exactly-once, consumer group rebalancing |
| MQTT | QoS levels, session persistence, topic wildcards, ACL |
| Load testing | Coordinated omission error, open vs closed loop load model |
| PG internals | MVCC, dead tuples, vacuum, WAL, checkpoint — the Monitor shows exactly these |
