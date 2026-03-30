# Highload Messenger — System Design Specification

**Sana:** 2026-03-30
**Maqsad:** Learning + Production — PostgreSQL limitini topish, keyin optimize qilish
**Scale:** 1M+ users, 50K RPS benchmark target

---

## 1. Umumiy Arxitektura

### 1.1 Applications

| # | App | Vazifasi | Tech |
|---|-----|----------|------|
| 1 | **Chat API** | Go monolith — auth, chat, group, channel, MQTT, Kafka consumer, DB write | Go |
| 2 | **Load Tester** | HTTP + MQTT load test, conflict scenariylar, fail analysis, gofakeit data gen | Go |
| 3 | **System Monitor** | PG + Kafka + MQTT metrikalari yig'ish va expose qilish | Go |
| 4 | **Dashboard UI** | Benchmark natijalar + DB metrics — real-time dashboards | React |
| 5 | **Web Client** | Minimal chat UI — demo va manual test uchun | React |

### 1.2 Infrastructure Services

| Service | Vazifasi | Port |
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
│                                                       │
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
│   │   ├── user/
│   │   │   ├── entity.go              # User entity
│   │   │   ├── value_objects.go       # Email, Phone, Username
│   │   │   └── repository.go          # Interface (port)
│   │   ├── chat/
│   │   │   ├── entity.go              # Message, Conversation entities
│   │   │   ├── value_objects.go       # MessageID, MessageType, MessageStatus
│   │   │   ├── events.go             # MessageSent, MessageDelivered, MessageRead
│   │   │   └── repository.go          # Interface
│   │   ├── group/
│   │   │   ├── entity.go              # Group, Member entities
│   │   │   ├── value_objects.go       # GroupRole, GroupPermission
│   │   │   ├── events.go             # MemberJoined, MemberLeft
│   │   │   └── repository.go
│   │   ├── channel/
│   │   │   ├── entity.go              # Channel, Subscriber entities
│   │   │   ├── events.go             # PostPublished
│   │   │   └── repository.go
│   │   └── auth/
│   │       ├── entity.go              # Session, Token
│   │       ├── value_objects.go       # Credentials, TokenPair
│   │       └── repository.go
│   │
│   ├── application/                   # APPLICATION LAYER (use cases)
│   │   ├── auth/
│   │   │   ├── register_usecase.go
│   │   │   ├── login_usecase.go
│   │   │   └── refresh_token_usecase.go
│   │   ├── chat/
│   │   │   ├── send_message_usecase.go
│   │   │   ├── get_history_usecase.go
│   │   │   └── mark_read_usecase.go
│   │   ├── group/
│   │   │   ├── create_group_usecase.go
│   │   │   ├── send_group_message_usecase.go
│   │   │   └── manage_members_usecase.go
│   │   ├── channel/
│   │   │   ├── create_channel_usecase.go
│   │   │   └── publish_post_usecase.go
│   │   └── user/
│   │       ├── update_profile_usecase.go
│   │       └── search_users_usecase.go
│   │
│   ├── infrastructure/                # INFRASTRUCTURE LAYER (adapters)
│   │   ├── persistence/
│   │   │   └── postgres/
│   │   │       ├── user_repo.go       # UserRepository implementation
│   │   │       ├── chat_repo.go
│   │   │       ├── group_repo.go
│   │   │       ├── channel_repo.go
│   │   │       ├── tx_manager.go      # Transaction manager
│   │   │       └── migrations/
│   │   ├── messaging/
│   │   │   ├── mqtt/
│   │   │   │   ├── client.go          # EMQX connection
│   │   │   │   ├── publisher.go
│   │   │   │   └── subscriber.go
│   │   │   └── kafka/
│   │   │       ├── producer.go
│   │   │       └── consumer.go        # Batch COPY consumer
│   │   └── config/
│   │       └── config.go
│   │
│   └── interfaces/                    # INTERFACE LAYER (ports in)
│       ├── http/
│       │   ├── router.go
│       │   ├── middleware/
│       │   │   ├── auth.go
│       │   │   └── ratelimit.go
│       │   ├── auth_handler.go
│       │   ├── user_handler.go
│       │   ├── chat_handler.go
│       │   ├── group_handler.go
│       │   └── channel_handler.go
│       └── mqtt/
│           ├── message_handler.go     # MQTT message processing
│           ├── presence_handler.go
│           └── typing_handler.go
│
├── pkg/                               # Shared/exported packages
│   ├── errors/
│   ├── logger/
│   └── validator/
│
├── migrations/
├── Dockerfile
├── docker-compose.yml
└── go.mod
```

### 2.2 DDD Qoidalari

1. **Domain layer** — hech qanday framework/library ga bog'liq emas, faqat pure Go
2. **Repository interfaces** domain da, implementation infrastructure da
3. **Use cases** — har bir business operation alohida fayl
4. **Domain events** — `MessageSent`, `MemberJoined` — Kafka ga publish bo'ladi
5. **Value Objects** — `MessageID`, `Email` kabi narsalar validation bilan

### 2.3 MQTT Topic Structure

```
chat/user/{userID}/inbox         # 1:1 xabarlar
chat/group/{groupID}/messages    # Guruh xabarlari
chat/channel/{channelID}/feed    # Kanal xabarlari
chat/user/{userID}/presence      # Online/offline status
chat/user/{userID}/typing        # Typing indicator
```

### 2.4 Kafka Topics

```
messages.created      → yangi xabarlar (chat_id bo'yicha partitioned)
messages.edited       → tahrirlangan xabarlar
messages.deleted      → o'chirilgan xabarlar
messages.read         → read receipts
attachments.uploaded  → media fayl metadata
```

### 2.5 Message Flow

1. User MQTT orqali xabar yuboradi → EMQX broker qabul qiladi
2. Chat API EMQX dan subscribe qilib xabarni oladi
3. Xabarni Kafka ga produce qiladi (DB ga yozish uchun)
4. Internal Kafka consumer batch COPY bilan PG ga yozadi
5. Qabul qiluvchining MQTT topic iga publish qiladi (real-time delivery)

### 2.6 DB Write Strategy (Kafka Consumer)

```
Kafka → Consumer → Ring Buffer → Batch Writer → PgBouncer → PostgreSQL
                                   │
                        Flush triggers:
                        - Buffer 1000 ta xabar to'lganda
                        - Yoki har 100ms da (qaysi biri oldin bo'lsa)
```

**Optimizatsiyalar:**
- **COPY protocol** — INSERT emas, COPY ishlatiladi (10x tezroq)
- **PgBouncer** — connection pooling (100 connection → 1000 concurrent)
- **Batch size** — 1000 rows per batch
- **Multiple workers** — Kafka partitions = parallel consumers
- **Prepared statements** — query parse overhead yo'q

---

## 3. Database Schema

To'liq schema: [telegram-db-schema-design.md](../telegram-db-schema-design.md)

**Xulosa:** 18 ta table, 11 ta ENUM, 64 ta hash partition (messages), UUID ID format, JSONB ishlatilmaydi.

### 3.1 Asosiy tablolar

| # | Table | Vazifasi |
|---|-------|---------|
| 1 | `users` | Foydalanuvchilar |
| 2 | `sessions` | Device sessions |
| 3 | `user_contacts` | Kontaktlar / bloklash |
| 4 | `chats` | Barcha chat turlari (private, group, supergroup, channel) |
| 5 | `chat_default_permissions` | Chat uchun default ruxsatlar |
| 6 | `chat_members` | Chat a'zolari |
| 7 | `chat_member_permissions` | A'zo-specific ruxsat override'lari |
| 8 | `chat_invites` | Invite linklar |
| 9 | `chat_join_requests` | Kirish so'rovlari |
| 10 | `chat_member_actions` | Kim kimni qo'shdi/chiqardi log |
| 11 | `pinned_messages` | Pin qilingan xabarlar |
| 12 | `messages` | Xabarlar (64 hash partition) |
| 13 | `media_files` | Fayllar registri (S3/MinIO) |
| 14 | `message_attachments` | Xabarga biriktirilgan fayllar |
| 15 | `read_receipts` | O'qilganlik kursori |
| 16 | `chat_notification_settings` | Per-chat notification sozlamalari |
| 17 | `push_notifications` | Push notification queue |
| 18 | `push_tokens` | Device push tokenlari |

### 3.2 PostgreSQL Optimizatsiyalar (50K RPS)

- **Hash Partitioning** — messages tablosi chat_id bo'yicha 64 partition
- **Batch COPY** — INSERT emas, COPY protocol (10x tezroq)
- **PgBouncer** — connection pooling
- **Prepared statements** — query parse overhead yo'q
- **Partial indexes** — WHERE condition bilan faqat kerakli rows

---

## 4. Transactions

### 4.1 Transaction kerak bo'lgan operatsiyalar

| Operatsiya | Tablolar | Nima uchun |
|-----------|----------|-----------|
| Xabar yuborish | messages + chats.last_message_id + attachments | Hammasi yoki hech biri |
| Guruh yaratish | chats + chat_members + chat_default_permissions | Owner member bo'lishi shart |
| A'zo qo'shish | chat_members + chat_member_actions | Log bilan birga |
| A'zo chiqarish/ban | chat_members + chat_member_permissions + chat_member_actions | Cleanup + log |
| Xabar o'chirish | messages + message_attachments + pinned_messages | Bog'liq datani tozalash |
| Forward xabar | messages (yangi) + original metadata | Atomic copy |
| Read receipt | read_receipts UPSERT | Concurrent update |
| Invite approve | chat_join_requests + chat_members + chat_member_actions | Status + membership |
| User register | users + sessions | Birgalikda yaratish |

### 4.2 Transaction Isolation Levels

| Case | Isolation Level | Sababi |
|------|----------------|--------|
| Oddiy CRUD | READ COMMITTED (default) | Yetarli |
| Read receipt UPSERT | READ COMMITTED + ON CONFLICT | Concurrent safe |
| Concurrent message send | READ COMMITTED | Partition bo'yicha alohida |
| Invite use_count increment | SELECT FOR UPDATE | Race prevention |
| last_message_id update | Async via Kafka | Hot row muammosini oldini olish |

### 4.3 Highload Transaction Muammolari

| Muammo | Qachon bo'ladi | Yechim |
|--------|---------------|--------|
| Deadlock | 2 ta user bir vaqtda bir-birini guruhga qo'shsa | Consistent lock ordering |
| Lock contention | chats.last_message_id hot row | Async update via Kafka |
| Long transaction | Media upload + message insert | Faylni oldin yuklash, keyin transaction |
| Connection starvation | 50K RPS da har biri transaction ochsa | PgBouncer + batch COPY |

---

## 5. APP 2: Load Tester

### 5.1 Project Structure

```
load-tester/
├── cmd/runner/main.go
├── internal/
│   ├── generator/                   # Fake data (gofakeit)
│   │   ├── user_generator.go
│   │   ├── message_generator.go
│   │   ├── chat_generator.go
│   │   └── media_generator.go
│   ├── loader/                      # Load generators
│   │   ├── http_loader.go           # HTTP request load
│   │   ├── mqtt_loader.go           # MQTT client simulation
│   │   ├── write_loader.go          # Write-focused load
│   │   ├── read_loader.go           # Read-focused load
│   │   └── mixed_loader.go          # Mixed 70/30 read/write
│   ├── tracker/                     # Request tracking
│   │   ├── request_tracker.go       # Success/fail/latency per request
│   │   ├── error_classifier.go      # Fail sabablarini guruhlash
│   │   └── counter.go               # Atomic counters
│   ├── analyzer/                    # Results analysis
│   │   ├── report_generator.go
│   │   ├── comparison.go            # Scenariylar solishtirish
│   │   └── bottleneck.go            # Bottleneck detection
│   └── output/
│       ├── terminal.go              # Real-time terminal dashboard
│       ├── csv_export.go
│       └── json_export.go
├── scenarios/
│   ├── happy_path/
│   │   ├── write_50k_rps.yaml
│   │   ├── read_load.yaml
│   │   └── mixed_70_30.yaml
│   ├── conflict/
│   │   ├── deadlock_provoke.yaml
│   │   ├── concurrent_group_join.yaml
│   │   ├── invite_overuse.yaml
│   │   ├── double_send.yaml
│   │   ├── permission_race.yaml
│   │   ├── read_receipt_storm.yaml
│   │   └── edit_delete_race.yaml
│   └── stress/
│       ├── connection_exhaust.yaml
│       ├── partition_boundary.yaml
│       └── batch_partial_fail.yaml
├── Dockerfile
└── go.mod
```

### 5.2 Test Endpoints

```
# Write endpoints
POST   /api/messages              — bitta xabar yozish
POST   /api/messages/batch        — batch yozish (1000 ta)

# Read endpoints
GET    /api/messages?chat_id=X&limit=50    — chat history
GET    /api/messages/:id                    — bitta xabar
GET    /api/chats/:id/stats                 — unread count, last message

# Mixed scenario
POST   /api/benchmark/mixed        — 70/30 read/write mix
```

### 5.3 Happy Path Testlari

| Test | Nima tekshiriladi |
|------|------------------|
| Pure Write 50K RPS | PG qancha bardosh beradi |
| Pure Read | Index ishlayaptimi, cache hit ratio |
| Mixed 70/30 | Real-world simulyatsiya |
| Burst Write | 5 soniyada 100K xabar — WAL, checkpoint stress |
| Read under Write load | 50K yozilayotganda read latency |

### 5.4 Conflict & Race Condition Testlari

| # | Scenario | Nima qilinadi | Kutilgan natija |
|---|----------|--------------|-----------------|
| 1 | Double message send | Bitta user bitta xabarni 2 marta yuboradi | Idempotent — 1 ta message |
| 2 | Concurrent group join | 100 ta user bir vaqtda join | max_members limit ishlasin |
| 3 | Same user kick + send | A yozayotganda B chiqaradi | Graceful handle |
| 4 | Deadlock provoke | A→B qo'shadi, B→A qo'shadi bir vaqtda | Detect + retry |
| 5 | last_message_id race | 1000 ta xabar bir vaqtda bitta chatga | Eng oxirgisi to'g'ri bo'lsin |
| 6 | Read receipt storm | 500 ta user bir vaqtda "read" | UPSERT — data yo'qolmasin |
| 7 | Invite overuse | max_uses=10, 100 ta concurrent | Faqat 10 tasi o'tsin |
| 8 | Double registration | Bitta phone 2 ta concurrent register | 1 yaratilsin, 1 error |
| 9 | Edit + Delete race | A edit, B delete bir vaqtda | 1 ta operation yutsin |
| 10 | Group delete + send | Admin o'chiradi, user yozadi | Xabar reject bo'lsin |
| 11 | Permission change + action | Admin olib tashlaydi, user qiladi | Permission enforce |
| 12 | Session expire + request | Token expire vaqtida request | 401, partial op yo'q |
| 13 | Partition boundary | 2 xabar turli partitionga | Transaction ishlashi kerak |
| 14 | Batch insert partial fail | 1000 dan 1 tasi invalid | Rollback yoki skip — aniq strategiya |
| 15 | Connection pool exhaust | Pool limiti yetganda | Graceful 503, hang yo'q |

---

## 6. APP 3: System Monitor

PG, Kafka, MQTT metrikalari yig'adi va Prometheus formatda expose qiladi.

### 6.1 PostgreSQL Metrikalari

- Active / idle / waiting connections
- Running queries + duration
- Slow queries (> 100ms)
- Partition stats — size, row count, balans
- Table sizes, dead tuples, last vacuum
- Index usage (used vs unused)
- Lock monitor — row locks, deadlocks, wait time
- WAL stats — size, flush rate
- Cache hit ratio
- Disk I/O — read/write IOPS

### 6.2 Kafka Metrikalari

- Consumer lag per partition
- Partition balance
- Throughput per topic (messages/sec, bytes/sec)
- Producer ack latency

### 6.3 MQTT Metrikalari

- Connected clients count
- Message rate (pub/sub per second)
- Subscription count
- Connection/disconnection rate

---

## 7. APP 4: Dashboard UI (React)

2 ta asosiy page:

### 7.1 Benchmark Dashboard

| Panel | Vizualizatsiya |
|-------|---------------|
| RPS Graph | Real-time line chart (write/read/mixed) |
| Latency Heatmap | P50, P95, P99 vaqt bo'yicha |
| Error Rate | Fail % + error type breakdown |
| Throughput | MB/s yozilgan/o'qilgan |
| Comparison Table | Scenariylar yon-yoniga |
| Failure Analysis | Pie chart — connection pool, timeout, deadlock |
| Goroutine/Memory | Chat API pprof metrikalari |
| Scenario History | Oldingi testlar ro'yxati |
| Bottleneck List | Topilgan muammolar — severity sorted |
| Conflict Test Results | Pass/fail per scenario + root cause |

### 7.2 DB Dashboard

| Panel | Vizualizatsiya |
|-------|---------------|
| Connections | Active/idle/waiting — real-time gauge |
| Running Queries | Table — query, duration, state |
| Slow Query Log | > 100ms querylar + EXPLAIN |
| Partition Stats | 64 partition — size, rows, balans |
| Table Sizes | Rows, size, dead tuples, last vacuum |
| Index Usage | Used vs unused indexes |
| Lock Monitor | Locks, deadlocks, wait time |
| WAL Stats | Size, flush rate |
| Cache Hit Ratio | Gauge — 99% dan past = warning |
| Disk I/O | IOPS, throughput |

---

## 8. APP 5: Web Client (React)

Minimal chat UI — demo va manual test uchun.

### 8.1 Sahifalar

- Login / Register
- Chat list (conversations)
- Chat view (messages, send, reply)
- Group/Channel create
- User profile

### 8.2 MQTT Integration

- MQTT over WebSocket (EMQX WebSocket port)
- Real-time message delivery
- Typing indicators
- Online/offline presence

---

## 9. Infrastructure

### 9.1 Docker Compose Services

```yaml
services:
  chat-api:       # Go monolith (APP 1)
  load-tester:    # Load testing tool (APP 2)
  system-monitor: # Metrics collector (APP 3)
  dashboard-ui:   # React dashboards (APP 4)
  web-client:     # React chat UI (APP 5)

  postgres:       # PostgreSQL 16
  pgbouncer:      # Connection pooler
  kafka:          # Apache Kafka (KRaft mode)
  emqx:           # MQTT broker
  minio:          # S3-compatible storage
  prometheus:     # Metrics collection
  grafana:        # Monitoring dashboards
```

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

### 9.3 Scaling (Keyinroq)

Docker Compose → Kubernetes:
- Har bir app alohida Deployment
- HPA (Horizontal Pod Autoscaler) — CPU/memory bo'yicha
- Chat API — DDD modullarni alohida service qilib ajratish mumkin

---

## 10. Monolith → Microservices O'tish Rejasi

Kerak bo'lganda DDD modullarni alohida service qilib chiqarish:

```
Monolith (hozir)              Microservices (kerak bo'lganda)
├─ auth/       ──────────►    Auth Service
├─ user/       ──────────►    User Service
├─ chat/       ──────────►    Chat Service
├─ group/      ──────────►    Group Service
├─ channel/    ──────────►    Channel Service
└─ kafka consumer ────────►   DB Writer Service
```

Har bir module allaqachon alohida domain, repository interface, use case — faqat binary ajratish qoladi.
