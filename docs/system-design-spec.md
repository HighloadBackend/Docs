# Highload Messenger — System Design Specification

**Date:** 2026-03-30
**Goal:** Learning + Production — find PostgreSQL's limit, then optimize
**Scale:** 1M+ users, 50K RPS benchmark target

---

## 1. Overall Architecture

### 1.1 Applications

| # | App | Purpose | Tech |
|---|-----|----------|------|
| 1 | **Chat API** | Go monolith — auth, chat, group, channel, MQTT, Kafka consumer, DB write | Go |
| 2 | **Load Tester** | HTTP + MQTT load test, conflict scenarios, failure analysis, gofakeit data gen | Go |
| 3 | **System Monitor** | Collect and expose PG + Kafka + MQTT metrics | Go |
| 4 | **Dashboard UI** | Benchmark results + DB metrics — real-time dashboards | React |
| 5 | **Web Client** | Minimal chat UI — for demo and manual testing | React |

### 1.2 Infrastructure Services

| Service | Purpose | Port |
|---------|----------|------|
| PostgreSQL 16 | Primary database (64 hash partitions) | 5432 |
| PgBouncer | Connection pooling | 6432 |
| Apache Kafka (KRaft) | Message queue, no Zookeeper | 9092 |
| EMQX | MQTT broker | 1883 / 18083 (dashboard) |
| MinIO | S3-compatible file storage | 9000 |
| Prometheus | Metrics collection | 9090 |
| Grafana | Monitoring dashboards | 3000 |

### 1.3 System Diagram

```
┌──────────────┐     MQTT(1883)    ┌─────────────────┐
│  Web Client  │◄──────────────────►│   EMQX Broker   │
│  (React)     │     WebSocket      │   (MQTT)        │
└──────────────┘                    └────────┬────────┘
       │ HTTP                                │ subscribe
       ▼                                     ▼
┌──────────────────────────────────────────────────────┐
│              Chat API (Go Monolith)                   │
│  ┌─────────┐ ┌──────┐ ┌───────┐ ┌────────┐ ┌──────┐ │
│  │  Auth   │ │ User │ │ Chat  │ │ Group  │ │Channel│ │
│  │ module  │ │module│ │module │ │module  │ │module │ │
│  └─────────┘ └──────┘ └───────┘ └────────┘ └──────┘ │
│         │                  │                          │
│    Read │           Produce│to Kafka                  │
│    from │                  ▼                          │
│    PG   │         ┌──────────────┐                   │
│         │         │ Kafka Topics │                   │
│         │         └──────┬───────┘                   │
│         │         consume│+ batch COPY               │
└─────────┼────────────────┼───────────────────────────┘
          │                │
          ▼                ▼
   ┌────────────┐  ┌────────────┐
   │ PgBouncer  │←─┤  Internal  │
   └─────┬──────┘  │  Consumer  │
         ▼         └────────────┘
   ┌────────────┐
   │ PostgreSQL │
   │ (64 part.) │
   └────────────┘

   ┌────────────┐
   │ MinIO (S3) │  ← media files
   └────────────┘
```

---

## 2. APP 1: Chat API (Go Monolith) — DDD Architecture

### 2.1 Project Structure

```
chat-api/
├── cmd/
│   └── server/
│       └── main.go                    # Entry point, DI, bootstrap
│
├── internal/
│   ├── domain/                        # DOMAIN LAYER (pure business logic)
│   │   ├── user/                      # User entity, value objects, repository interface
│   │   ├── chat/                      # Message/Conversation entities, events, repository
│   │   ├── group/                     # Group/Member entities, events, repository
│   │   ├── channel/                   # Channel/Subscriber entities, events, repository
│   │   └── auth/                      # Session/Token entities, value objects, repository
│   │
│   ├── application/                   # APPLICATION LAYER (use cases)
│   │   ├── auth/                      # register, login, refresh_token use cases
│   │   ├── chat/                      # send_message, get_history, mark_read
│   │   ├── group/                     # create_group, send_group_message, manage_members
│   │   ├── channel/                   # create_channel, publish_post
│   │   └── user/                      # update_profile, search_users
│   │
│   ├── infrastructure/                # INFRASTRUCTURE LAYER (adapters)
│   │   ├── persistence/postgres/      # repository implementations, tx_manager, migrations
│   │   ├── messaging/mqtt/            # EMQX client, publisher, subscriber
│   │   ├── messaging/kafka/           # producer, batch-COPY consumer
│   │   └── config/
│   │
│   └── interfaces/                    # INTERFACE LAYER (inbound ports)
│       ├── http/                      # router, middleware (auth, ratelimit), handlers
│       └── mqtt/                      # message/presence/typing handlers
│
├── pkg/                               # Shared/exported packages (errors, logger, validator)
├── migrations/
├── Dockerfile
├── docker-compose.yml
└── go.mod
```

### 2.2 DDD Rules

1. **Domain layer** — depends on no framework/library, pure Go only.
2. **Repository interfaces** live in the domain; implementations in infrastructure.
3. **Use cases** — each business operation is its own file.
4. **Domain events** — `MessageSent`, `MemberJoined` — published to Kafka.
5. **Value Objects** — things like `MessageID`, `Email` with validation.

### 2.3 MQTT Topic Structure

```
chat/user/{userID}/inbox         # 1:1 messages
chat/group/{groupID}/messages    # Group messages
chat/channel/{channelID}/feed    # Channel messages
chat/user/{userID}/presence      # Online/offline status
chat/user/{userID}/typing        # Typing indicator
```

### 2.4 Kafka Topics

```
messages.created      → new messages (partitioned by chat_id)
messages.edited       → edited messages
messages.deleted      → deleted messages
messages.read         → read receipts
attachments.uploaded  → media file metadata
```

### 2.5 Message Flow

1. User sends a message via MQTT → EMQX broker receives it.
2. Chat API subscribes to EMQX and receives the message.
3. It produces the message to Kafka (for DB write).
4. The internal Kafka consumer writes to PG via batch COPY.
5. It publishes to the recipient's MQTT topic (real-time delivery).

### 2.6 DB Write Strategy (Kafka Consumer)

```
Kafka → Consumer → Ring Buffer → Batch Writer → PgBouncer → PostgreSQL
                                   │
                        Flush triggers:
                        - Buffer reaches 1000 messages
                        - Or every 100ms (whichever comes first)
```

**Optimizations:**
- **COPY protocol** — COPY instead of INSERT (10x faster)
- **PgBouncer** — connection pooling (100 connections → 1000 concurrent)
- **Batch size** — 1000 rows per batch
- **Multiple workers** — Kafka partitions = parallel consumers
- **Prepared statements** — no query parse overhead

---

## 3. Database Schema

Full schema: [db-schema-design.md](../db-schema-design.md)

**Summary:** 18 tables, 11 ENUMs, 64 hash partitions (messages), UUID ID format, no JSONB.

### 3.2 PostgreSQL Optimizations (50K RPS)

- **Hash Partitioning** — messages table has 64 partitions by chat_id
- **Batch COPY** — COPY protocol instead of INSERT (10x faster)
- **PgBouncer** — connection pooling
- **Prepared statements** — no query parse overhead
- **Partial indexes** — WHERE conditions so only relevant rows are indexed

---

## 4. Transactions

### 4.1 Operations requiring transactions

| Operation | Tables | Why |
|-----------|----------|-----------|
| Send message | messages + chats.last_message_id + attachments | All or nothing |
| Create group | chats + chat_members + chat_default_permissions | Owner must become member |
| Add member | chat_members + chat_member_actions | Together with the log |
| Remove/ban member | chat_members + chat_member_permissions + chat_member_actions | Cleanup + log |
| Delete message | messages + message_attachments + pinned_messages | Clean up related data |
| Forward message | messages (new) + original metadata | Atomic copy |
| Read receipt | read_receipts UPSERT | Concurrent update |
| Approve invite | chat_join_requests + chat_members + chat_member_actions | Status + membership |
| User register | users + sessions | Created together |

### 4.2 Transaction Isolation Levels

| Case | Isolation Level | Reason |
|------|----------------|--------|
| Ordinary CRUD | READ COMMITTED (default) | Sufficient |
| Read receipt UPSERT | READ COMMITTED + ON CONFLICT | Concurrent safe |
| Concurrent message send | READ COMMITTED | Separate per partition |
| Invite use_count increment | SELECT FOR UPDATE | Race prevention |
| last_message_id update | Async via Kafka | Avoid hot-row problem |

### 4.3 Highload Transaction Problems

| Problem | When it happens | Solution |
|--------|---------------|--------|
| Deadlock | Two users add each other to a group at the same time | Consistent lock ordering |
| Lock contention | chats.last_message_id hot row | Async update via Kafka |
| Long transaction | Media upload + message insert | Upload the file first, then start the transaction |
| Connection starvation | Every request opening a transaction at 50K RPS | PgBouncer + batch COPY |

---

## 5. APP 2: Load Tester

### 5.2 Test Endpoints

```
# Write endpoints
POST   /api/messages              — write a single message
POST   /api/messages/batch        — batch write (1000)

# Read endpoints
GET    /api/messages?chat_id=X&limit=50    — chat history
GET    /api/messages/:id                    — single message
GET    /api/chats/:id/stats                 — unread count, last message

# Mixed scenario
POST   /api/benchmark/mixed        — 70/30 read/write mix
```

### 5.3 Happy Path Tests

| Test | What is checked |
|------|------------------|
| Pure Write 50K RPS | How much PG can withstand |
| Pure Read | Are indexes working, cache hit ratio |
| Mixed 70/30 | Real-world simulation |
| Burst Write | 100K messages in 5 seconds — WAL, checkpoint stress |
| Read under Write load | Read latency while writing 50K |

### 5.4 Conflict & Race Condition Tests

| # | Scenario | What is done | Expected result |
|---|----------|--------------|-----------------|
| 1 | Double message send | One user sends the same message twice | Idempotent — 1 message |
| 2 | Concurrent group join | 100 users join at the same time | max_members limit holds |
| 3 | Same user kick + send | B removes A while A is writing | Graceful handling |
| 4 | Deadlock provoke | A→B adds, B→A adds simultaneously | Detect + retry |
| 5 | last_message_id race | 1000 messages to one chat at once | The last one is correct |
| 6 | Read receipt storm | 500 users mark "read" at once | UPSERT — no data lost |
| 7 | Invite overuse | max_uses=10, 100 concurrent | Only 10 succeed |
| 8 | Double registration | One phone registered twice concurrently | 1 created, 1 error |
| 9 | Edit + Delete race | A edits, B deletes at the same time | One operation wins |
| 10 | Group delete + send | Admin deletes, user writes | Message rejected |
| 11 | Permission change + action | Admin revokes, user acts | Permission enforced |
| 12 | Session expire + request | Request during token expiry | 401, no partial op |
| 13 | Partition boundary | 2 messages to different partitions | Transaction must work |
| 14 | Batch insert partial fail | 1 of 1000 invalid | Rollback or skip — clear strategy |
| 15 | Connection pool exhaust | When the pool limit is hit | Graceful 503, no hang |

---

## 6. APP 3: System Monitor

Collects PG, Kafka, MQTT metrics and exposes them in Prometheus format.

### 6.1 PostgreSQL Metrics

Active / idle / waiting connections · running queries + duration · slow queries (> 100ms) · partition stats (size, row count, balance) · table sizes, dead tuples, last vacuum · index usage (used vs unused) · lock monitor (row locks, deadlocks, wait time) · WAL stats (size, flush rate) · cache hit ratio · disk I/O (read/write IOPS).

### 6.2 Kafka Metrics

Consumer lag per partition · partition balance · throughput per topic (messages/sec, bytes/sec) · producer ack latency.

### 6.3 MQTT Metrics

Connected clients count · message rate (pub/sub per second) · subscription count · connection/disconnection rate.

---

## 7. APP 4: Dashboard UI (React)

### 7.1 Benchmark Dashboard

RPS graph (real-time line chart) · latency heatmap (P50/P95/P99) · error rate + type breakdown · throughput (MB/s) · comparison table · failure analysis (pie) · goroutine/memory (pprof) · scenario history · bottleneck list (severity sorted) · conflict test results (pass/fail + root cause).

### 7.2 DB Dashboard

Connections (active/idle/waiting gauge) · running queries table · slow query log (> 100ms + EXPLAIN) · partition stats (64 partitions) · table sizes · index usage · lock monitor · WAL stats · cache hit ratio (< 99% = warning) · disk I/O.

---

## 8. APP 5: Web Client (React)

Minimal chat UI for demo and manual testing.

### 8.1 Pages

Login / Register · chat list (conversations) · chat view (messages, send, reply) · group/channel create · user profile.

### 8.2 MQTT Integration

MQTT over WebSocket (EMQX WebSocket port) · real-time message delivery · typing indicators · online/offline presence.

---

## 9. Infrastructure

### 9.1 Docker Compose Services

`chat-api`, `load-tester`, `system-monitor`, `dashboard-ui`, `web-client`, `postgres`, `pgbouncer`, `kafka`, `emqx`, `minio`, `prometheus`, `grafana`.

### 9.2 Port Mapping

| Service | Port |
|---------|------|
| Chat API (HTTP) | 8080 |
| EMQX (MQTT) | 1883 |
| EMQX Dashboard | 18083 |
| Kafka | 9092 |
| PostgreSQL | 5432 |
| PgBouncer | 6432 |
| Grafana | 3000 |
| MinIO | 9000 |
| Dashboard UI | 3001 |
| Web Client | 3002 |
| Prometheus | 9090 |

### 9.3 Scaling (Later)

Docker Compose → Kubernetes: each app as its own Deployment; HPA (Horizontal Pod Autoscaler) by CPU/memory; Chat API DDD modules can be split into separate services. See [Kubernetes Deployment](kubernetes-deployment.md).

---

## 10. Monolith → Microservices Transition Plan

When needed, extract DDD modules into separate services:

```
Monolith (now)               Microservices (when needed)
├─ auth/       ──────────►    Auth Service
├─ user/       ──────────►    User Service
├─ chat/       ──────────►    Chat Service
├─ group/      ──────────►    Group Service
├─ channel/    ──────────►    Channel Service
└─ kafka consumer ────────►   DB Writer Service
```

Each module is already a separate domain with a repository interface and use cases — only the binary split remains.
