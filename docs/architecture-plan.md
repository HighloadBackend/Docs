# Highload Messenger — Arxitektura Plan (O'quv hujjati)

**Sana:** 2026-07-16
**Maqsad:** Kod yozishdan oldin tizimni to'liq tushunish — har bir arxitektura qarori *nima uchun* qilinganini o'rganish
**Asos:** [system-design-spec.md](system-design-spec.md) va [db-schema-design.md](../db-schema-design.md)

Bu hujjat spec'ni takrorlamaydi — uni **chuqurlashtiradi**: raqamlar bilan asoslaydi, muqobillarni solishtiradi, failure mode'larni tahlil qiladi va o'rganish tartibini beradi.

---

## 1. Capacity Estimation — Raqamlar bilan asoslash

Har qanday highload dizayn "back-of-envelope" hisobdan boshlanadi. 50K RPS nimani anglatadi?

### 1.1 Yuk taqsimoti (mixed 70/30)

| Ko'rsatkich | Hisob | Natija |
|---|---|---|
| Read RPS | 50K × 0.7 | **35K read/s** |
| Write RPS | 50K × 0.3 | **15K write/s** |
| Peak/avg nisbati | Odatda 5–10x | Sutkalik o'rtacha ~2–3K write/s |

### 1.2 Xabar hajmi

Bitta `messages` row (UUID'lar ko'p bo'lgani uchun og'irroq):

| Qism | Hajm |
|---|---|
| Tuple header (PG) | 23 B |
| id + chat_id + sender_id (3 × UUID) | 48 B |
| reply/thread/forward UUID'lar (ko'pincha NULL) | ~0–80 B |
| text_content (o'rtacha) | ~100 B |
| timestamps + flags | ~30 B |
| **Jami (o'rtacha)** | **~250–350 B** |

### 1.3 Kelib chiqadigan yuklar

| Ko'rsatkich | Hisob | Natija |
|---|---|---|
| Heap yozish (peak) | 15K/s × 300 B | ~4.5 MB/s |
| WAL amplification | ×2–3 (index'lar, full-page writes) | **~10–15 MB/s WAL** |
| Kunlik hajm (avg 3K w/s) | 3K × 86 400 × 300 B | **~78 GB/kun** (indexlarsiz) |
| 64 partition'ga bo'lganda | 78 GB / 64 | ~1.2 GB/kun/partition |
| Kafka throughput | 15K msg/s × ~500 B (envelope bilan) | ~7.5 MB/s — Kafka uchun arzimas |
| EMQX fan-out | 15K msg × o'rtacha 5 recipient | 75K MQTT publish/s |

**Xulosa:** bottleneck Kafka ham, EMQX ham emas — **PostgreSQL write path va disk I/O**. Shuning uchun butun dizayn PG'ni himoya qilishga qurilgan (batch COPY, PgBouncer, async update'lar). Bu loyihaning o'quv maqsadi ham shu: *PG limitini topish*.

### 1.4 Connection matematikasi

- 50K RPS, har request o'rtacha 5 ms DB vaqti olsa → bir vaqtda ~250 ta faol query.
- PG'da har connection = alohida process (~5–10 MB). 1000 ta direct connection = context switch va lock manager degradatsiyasi.
- **Yechim:** PgBouncer *transaction pooling* — minglab client connection → 100 ta server connection. `max_connections=200` yetadi.
- Batch COPY consumer'lar poolni chetlab, to'g'ridan-to'g'ri PG'ga ulansa ham bo'ladi (uzoq yashaydigan 4–8 connection).

---

## 2. Arxitektura qarorlari — Nima uchun aynan shunday?

### 2.1 Nima uchun sync INSERT emas, Kafka + batch COPY?

Bu — dizayndagi eng muhim qaror. Solishtiramiz:

| Yondashuv | Throughput | Latency | Durability | Murakkablik |
|---|---|---|---|---|
| Sync INSERT (har request) | ~5–10K/s (commit har biriga fsync) | Past (~5 ms) | Kuchli | Oddiy |
| Sync batch INSERT (multi-VALUES) | ~30K/s | O'rtacha | Kuchli | O'rtacha |
| **Kafka → batch COPY** | **100K+/s** | Yozish uchun yuqoriroq (~100 ms DB'gacha) | Kafka'da kuchli, PG'da eventual | Yuqori |

Asosiy tushuncha: **durability'ni PG'dan Kafka'ga ko'chiramiz**. Xabar Kafka'ga `acks=all` bilan yozilgach yo'qolmaydi — PG'ga yetib borishi 100 ms kechiksa ham. Bu Telegram'ga o'xshash tizimlarda standart pattern: log-first, DB-second.

Narxi: **read-your-writes** kafolati yo'qoladi — user xabar yuborib darhol history so'rasa, DB'da hali bo'lmasligi mumkin. Yechim: client o'z xabarini optimistic UI bilan ko'rsatadi (server `202 Accepted` + message_id qaytaradi), MQTT delivery esa Kafka produce'dan keyin darhol ketadi.

### 2.2 Nima uchun MQTT (EMQX), WebSocket server emas?

| Kriteriy | O'zimiz yozgan WS server | EMQX |
|---|---|---|
| 1M connection | Epoll tuning, o'zimiz qilamiz | Qutidan chiqadi (Erlang/OTP) |
| Fan-out (kanalga 100K subscriber) | O'zimiz routing yozamiz | Topic tree — optimallashtirilgan |
| QoS / offline queue | O'zimiz | QoS 1 + session persistence |
| Backpressure | O'zimiz | Broker darajasida |
| O'quv qiymati | WS internals | Broker semantikasi, pub/sub dizayn |

Connection state'ni (kim online, qaysi node'da) app'dan broker'ga chiqarish — bu Chat API'ni **stateless** qiladi, demak gorizontal scale oson. Bu "stateless service + stateful infra" printsipining klassik namunasi.

### 2.3 Nima uchun HASH partitioning (RANGE emas)?

Docs'da aytilgan, chuqurroq tahlil:

- **Asosiy query pattern:** `WHERE chat_id = X ORDER BY id DESC LIMIT 50` — chat history. HASH(chat_id) bilan bu **doim 1 partition** → partition pruning ishlaydi.
- RANGE(created_at) bo'lsa: history query *hamma* partition'ga tegadi (chat 3 yil yashashi mumkin), lekin eski datani DROP qilish oson bo'lardi.
- Trade-off: HASH'da **retention qiyin** — eski xabarlarni o'chirish `DELETE` talab qiladi (partition DROP emas). Messenger'da xabarlar odatda o'chirilmaydi, shuning uchun bu maqbul.
- 64 soni: 2 ning darajasi (keyin 128 ga split qilish oson), planner uchun yengil (~1000 partition'dan keyin planning vaqti sezilarli o'sadi), har partition ~1.2 GB/kun yukda bir necha yil boshqariladigan hajmda qoladi.

**O'rganish uchun savol:** nega composite partitioning (HASH by chat_id + sub-RANGE by time) qilmadik? — Javob: PG'da sub-partitioning mumkin, lekin 64×N partition planner overhead beradi; loyiha maqsadi limitni *topish*, premature optimization emas.

### 2.4 Nima uchun UUID (BIGSERIAL emas)? Va buning narxi

Afzalliklar: application-side generatsiya (DB roundtrip'siz, batch'da qulay), shard'lashga tayyor (global unique), ID'dan biznes ma'lumot sizmaydi.

**Narxi (buni bilish muhim):**
- 16 B vs 8 B — index hajmi ~2x.
- `gen_random_uuid()` (v4) — **random** → B-tree index'ga tartibsiz insert → page split'lar, cache locality yomon, WAL ko'proq.
- **Yaxshilash imkoniyati:** UUIDv7 (time-ordered) — PG 18'da built-in, PG 16'da application-side generatsiya qilamiz. Insert'lar index'ning "o'ng chetiga" tushadi — BIGSERIAL'ga yaqin performance, UUID afzalliklari saqlanadi. `ORDER BY id` ≈ `ORDER BY created_at` bo'lib qoladi — bu pagination'ni ham soddalashtiradi.
- **Benchmark g'oyasi (Load Tester uchun):** UUIDv4 vs UUIDv7 insert throughput'ini solishtirish — o'quv loyiha uchun ajoyib eksperiment.

### 2.5 Nima uchun JSONB yo'q?

Docs talabi. Asoslash: JSONB — schema'siz joylarda qulay, lekin (1) har query'da parse/detoast overhead, (2) statistika yo'qligi → planner xato baholaydi, (3) column-level constraint yo'q. 50K RPS'da har bir byte va har bir CPU cycle hisobda. Alohida column = to'g'ri tip, to'g'ri index, to'g'ri statistika.

### 2.6 Monolith → Microservices: nega monolith'dan boshlaymiz?

- 5 domen moduli bitta binary'da = bitta deploy, bitta transaction boundary, network hop yo'q.
- DDD chegaralari (domain/application/infrastructure/interfaces) **mantiqiy** ajratishni beradi — **fizik** ajratish (microservices) faqat kerak bo'lganda.
- Microservice'ga o'tish triggerlari: (a) modullar turlicha scale talab qilsa (masalan, channel fan-out alohida), (b) deploy tsikllari to'qnashsa, (c) jamoa o'ssa. 1 kishilik o'quv loyihada bularning hech biri yo'q.

---

## 3. Data Flow — 3 ta asosiy oqim

### 3.1 Write path (xabar yuborish)

```
Client ──HTTP POST /api/messages (client_message_id bilan)──►
Chat API:
  1. JWT validate (session cache)
  2. Permission check (chat_members — PG read yoki cache)
  3. message_id = UUIDv7 generate
  4. Kafka produce: topic=messages.created, key=chat_id, acks=all
  5. EMQX publish: chat/{type}/{id}/... (real-time delivery)
  6. HTTP 202 {message_id}
                                   ── shu yerda user uchun "yuborildi" ──
Kafka Consumer (alohida goroutine pool):
  7. Poll batch → ring buffer
  8. Flush trigger: 1000 msg YOKI 100 ms
  9. COPY messages_pXX FROM STDIN (binary format)
  10. Batch ichida: chats.last_message_id update (chat_id bo'yicha dedup)
  11. Kafka offset commit ← COPY muvaffaqiyatidan KEYIN (at-least-once)
```

**Muhim nozikliklar:**
- **Kafka key = chat_id** → bitta chat'ning xabarlari bitta Kafka partition'da, **tartib saqlanadi**.
- **Offset commit COPY'dan keyin** → consumer crash bo'lsa xabar yo'qolmaydi, qayta o'qiladi (at-least-once). Duplicate'dan `client_message_id` unique index himoya qiladi (idempotency, §5.1).
- **Delivery (5-qadam) DB yozuvini kutmaydi** — latency uchun. Trade-off: PG yozuvi fail bo'lsa, qabul qiluvchi xabarni ko'rgan, lekin history'da yo'q. Bunday holat monitoring'da alert bo'lishi kerak (consumer error rate).

### 3.2 Read path (history)

```
GET /api/messages?chat_id=X&before=<uuid>&limit=50
  → PgBouncer → PG:
    SELECT ... FROM messages
    WHERE chat_id = $1 AND id < $2 AND deleted_at IS NULL
    ORDER BY id DESC LIMIT 50;
  → 1 partition, idx_messages_not_deleted (chat_id, id) index — index-only'ga yaqin scan
```

- **Keyset pagination** (`id < $2`), OFFSET emas — OFFSET N bo'lsa PG baribir N row o'qiydi. UUIDv7 bilan `id` vaqt bo'yicha tartiblangani uchun bu to'g'ri ishlaydi.
- Unread count — `read_receipts` kursori + count. Katta chat'larda count qimmat → keyingi optimizatsiya: taxminiy count yoki denormalizatsiya (o'quv eksperimenti).

### 3.3 Delivery path (real-time)

```
EMQX topic'lari (docs 2.3):
  chat/user/{userID}/inbox      ← private: API ikkala user topic'iga publish
  chat/group/{groupID}/messages ← group: client'lar o'zi a'zo bo'lgan group topic'lariga subscribe
  chat/channel/{channelID}/feed ← channel: fan-out EMQX zimmasida (1 publish → N subscriber)
```

- **ACL muhim:** EMQX auth hook → Chat API endpoint — user faqat o'z topic'lariga va a'zo chat topic'lariga subscribe qila oladi. Busiz istalgan user istalgan chatni tinglaydi.
- Presence/typing — **faqat MQTT**, DB'ga yozilmaydi (ephemeral data DB'ga yozilmasligi kerak — bu ham printsip).
- Offline user → MQTT yetmaydi → push notification path: consumer `push_notifications` queue'ga yozadi → push worker FCM/APNs'ga (mock).

---

## 4. Schema'ga tuzatishlar (spec'dan farqlar)

Conflict testlar (spec §5.4) schema'da 2 ta kamchilikni ochadi:

### 4.1 Idempotency — `client_message_id`

Test №1 (double send → 1 message) uchun:

```sql
ALTER TABLE messages ADD COLUMN client_message_id UUID;
CREATE UNIQUE INDEX idx_messages_client_dedup
    ON messages (chat_id, sender_id, client_message_id)
    WHERE client_message_id IS NOT NULL;
```

Client har xabarga o'zi UUID beradi; retry'da o'sha UUID qayta yuboriladi. COPY batch'da duplicate kelsa — batch fail → fallback: batch'ni `INSERT ... ON CONFLICT DO NOTHING` bilan qayta yozish (bu ham spec'dagi test №14 "batch partial fail" strategiyasiga javob: **skip, rollback emas**).

### 4.2 OTP storage — `auth_otp_codes`

Auth flow (telefon + OTP mock) uchun:

```sql
CREATE TABLE auth_otp_codes (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    phone       VARCHAR(20) NOT NULL,
    code_hash   BYTEA       NOT NULL,          -- kod ochiq saqlanmaydi
    attempts    SMALLINT    NOT NULL DEFAULT 0, -- brute-force himoya (max 3)
    expires_at  TIMESTAMPTZ NOT NULL,           -- 5 daqiqa
    used_at     TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_otp_phone ON auth_otp_codes (phone, created_at DESC);
```

Auth flow: `POST /auth/send-code` (rate limit: 1/min/phone) → dev'da kod log'da/response'da → `POST /auth/verify` → user upsert + session yaratish → **access JWT (15 min, stateless)** + **refresh token (sessions.auth_token_hash, 90 kun)**. JWT stateless bo'lgani uchun har request'da DB'ga tegilmaydi — 50K RPS'da bu shart.

---

## 5. Consistency va Transactions — conflict scenariylar tahlili

Spec §5.4'dagi 15 scenariy — bu loyihaning o'quv yadrosi. Eng muhim 10 tasining *mexanizmi* (qolganlari — №3, 10, 11 permission check'ning transactional o'qilishi, №13 partition-aro transaction PG'da avtomatik ishlaydi, №14 esa §4.1'da yoritilgan):

| # | Scenariy | Mexanizm | Nima o'rgatadi |
|---|---|---|---|
| 1 | Double send | Unique index (§4.1) — DB oxirgi himoya chizig'i | Idempotency har doim storage darajasida bo'lishi kerak |
| 2 | Concurrent join (max_members) | `SELECT count(*) FROM chat_members WHERE chat_id=$1 FOR UPDATE`? Yo'q — **advisory lock** yoki `chats` row lock + count. Row lock oddiyroq | Check-then-act race — lock'siz READ COMMITTED'da ishlamaydi |
| 4 | Deadlock provoke | Lock ordering: 2 user'ni har doim UUID sort tartibida lock qilish | Deadlock'ni retry bilan emas, *ordering* bilan yo'qotish afzal |
| 5 | last_message_id race | Kafka partition ordering (key=chat_id) → consumer batch'da eng oxirgisi yoziladi | Serialization'ni lock'dan queue'ga ko'chirish |
| 6 | Read receipt storm | `INSERT ... ON CONFLICT (user_id, chat_id) DO UPDATE SET last_read_message_id = excluded.last_read_message_id WHERE excluded.updated_at > read_receipts.updated_at` | UPSERT + monotonic guard — eski update yangisini yenga olmaydi |
| 7 | Invite overuse | `UPDATE chat_invites SET use_count = use_count + 1 WHERE id=$1 AND (max_uses IS NULL OR use_count < max_uses) RETURNING *` — atomic conditional update, `SELECT FOR UPDATE`'dan ham yaxshi (1 roundtrip) | Atomic UPDATE > SELECT FOR UPDATE > app-level check |
| 8 | Double registration | `users.phone_number UNIQUE` + `ON CONFLICT` | Yana storage-level himoya |
| 9 | Edit + Delete race | Ikkalasi ham Kafka'ga event (key=chat_id) → tartibli apply; DB'da `WHERE deleted_at IS NULL` guard | Last-writer-wins vs guard semantikasi |
| 12 | Session expire | JWT exp check — request boshida, transaction ochilmasdan | Fail-fast: qimmat resursdan oldin arzon check |
| 15 | Pool exhaust | PgBouncer queue + app'da context timeout (masalan 2 s) → 503 | Graceful degradation, hang emas |

**Umumiy printsip (bu jadvaldan chiqadigan asosiy saboq):** racelarni yechishning ierarxiyasi bor, yuqoridan pastga afzal:
1. **Storage constraint** (unique index, CHECK) — hech qachon aldamaydi
2. **Atomic conditional update** (`UPDATE ... WHERE ... RETURNING`) — 1 roundtrip, lock qisqa
3. **Queue serialization** (Kafka key) — lock umuman yo'q
4. **Explicit lock** (`FOR UPDATE`, advisory) — oxirgi chora
5. App-level check-then-act — **hech qachon yolg'iz ishlatilmaydi**

---

## 6. Failure Modes — nima buzilishi mumkin va nima bo'ladi

| Komponent yiqildi | Ta'sir | Xatti-harakat | O'rganish |
|---|---|---|---|
| **Kafka** | Yangi xabar qabul qilinmaydi | API 503 qaytaradi (produce timeout ~2s). Read path ishlayveradi | Bulkhead: write va read path mustaqil |
| **PG** | Read'lar fail, write'lar Kafka'da to'planadi | Consumer retry + backoff; Kafka retention (24h+) buffer vazifasida — PG tiklangach hammasi yoziladi | Queue = damper. Recovery avtomatik |
| **EMQX** | Real-time delivery to'xtaydi | Xabarlar DB'ga yozilaveradi; client reconnect'da history'dan sync qiladi | Delivery best-effort, storage — source of truth |
| **Consumer lag o'sdi** | Xabarlar MQTT'da ko'rinadi, history'da kech | Monitoring alert (lag > N); consumer scale (Kafka partition soni = max parallelism) | Lag — eng muhim SLI'lardan biri |
| **PgBouncer** | Hamma DB access to'xtaydi | SPOF! Prod'da 2x PgBouncer + LB kerak; o'quv setup'da 1 ta maqbul | SPOF'larni sanashni o'rganish |
| **Disk to'ldi (WAL)** | PG yozishni to'xtatadi | Monitoring: WAL size, disk %; checkpoint tuning | Burst test (§5.3) aynan shuni provoke qiladi |

**Backpressure zanjiri:** Client → API (rate limit) → Kafka (retention buffer) → Consumer (ring buffer to'lsa poll to'xtaydi) → PG. Har bo'g'inda ortiqcha yuk *pastga o'tmaydi* — bu highload dizaynning skeleti.

---

## 7. Observability — nimani o'lchaymiz

SLI'lar (Service Level Indicators) — spec §6 metrikalaridan eng muhimlari:

| SLI | Target (boshlang'ich) | Nima uchun |
|---|---|---|
| Message send latency P99 (API → 202) | < 50 ms | User sezadigan asosiy ko'rsatkich |
| End-to-end delivery P99 (send → MQTT receive) | < 200 ms | Real-time'lik |
| Kafka consumer lag | < 10K msg | DB'ga yetish kechikishi |
| PG cache hit ratio | > 99% | Working set RAM'ga sig'ayaptimi |
| Error rate | < 0.1% | Umumiy sog'liq |
| p99 read query | < 20 ms | Index'lar ishlayaptimi |

Load Tester natijalari + System Monitor metrikalari Dashboard'da **yonma-yon** ko'rinishi kerak — "50K RPS berdim → PG'da nima bo'ldi" korrelyatsiyasi loyihaning asosiy o'quv qiymati.

---

## 8. Scaling Ladder — PG limitiga yetganda nima qilamiz

Loyiha maqsadi limitni topish. Topilgandan keyingi zinapoya (har biri alohida o'quv mavzu):

1. **Vertical + tuning** — `shared_buffers`, `max_wal_size`, `checkpoint_completion_target`, `synchronous_commit=off` (trade-off!), WAL alohida diskka
2. **Read replicas** — 70% read'ni replica'ga; replication lag bilan yashashni o'rganish (read-your-writes muammosi qaytadi)
3. **Caching layer** — Redis: chat list, unread counts, hot chat history (cache invalidation — Kafka event'lardan)
4. **Sharding** — 64 hash partition allaqachon "virtual shard" — chat_id bo'yicha N ta fizik PG'ga ko'chirish tabiiy davom (Citus yoki application-level routing)
5. **Microservices** — spec §10 bo'yicha, DDD modullar tayyor

Bu tartib muhim: har qadam oldingisidan ~10x qimmat (operatsion murakkablikda). Real tizimlar ko'pincha 2–3-qadamda to'xtaydi.

---

## 9. Qurish bosqichlari (kelajakda kod yozilganda)

| Bosqich | Nima | Tugash mezoni | O'rganish fokusi |
|---|---|---|---|
| 1 | Infra + 11 migration | `docker compose up` → healthy; 18 table + 64 partition | Docker Compose, PG partitioning, PgBouncer config |
| 2 | Chat API (auth → messages → MQTT → media) | E2E xabar oqimi + integration testlar | Go DDD, pgx COPY, Kafka consumer, JWT |
| 3 | Load Tester | 50K RPS benchmark + 15 conflict test report | Load generation, latency o'lchash (coordinated omission!), race testlari |
| 4 | System Monitor | Prometheus'da PG/Kafka/MQTT metrikalari | pg_stat_*, JMX/Kafka API, observability |
| 5 | Dashboard + Web Client | Real-time dashboard + ishlaydigan chat UI | React, MQTT over WebSocket |

Texnik stack qarori (Go kutubxonalari) 2-bosqich boshida qabul qilinadi. Default tavsiya: **chi + pgx/v5 + franz-go + paho** (minimal dependency, COPY support, eng tez Kafka client).

---

## 10. Ochiq savollar (keyingi sessiyalarga)

1. Go HTTP framework tanlovi (chi vs fiber) — 2-bosqichda
2. Message retention siyosati — hech qachon o'chmaydimi? (HASH partitioning'da DELETE qimmat)
3. Full-text search — GIN index 50K write/s'da qimmat (har insert index update). Alohida search service (masalan, async index) kerakmi? Benchmark ko'rsatadi
4. `synchronous_commit=off` eksperimenti — qancha throughput beradi, qancha durability yo'qotamiz
5. UUIDv4 vs UUIDv7 benchmark natijasi

---

## 11. O'rganish uchun asosiy manbalar mavzu bo'yicha

| Mavzu | Nimani o'rganish |
|---|---|
| PG partitioning | Partition pruning, `EXPLAIN` bilan tekshirish, planner limits |
| COPY protocol | Nima uchun INSERT'dan 10x tez (parse yo'q, WAL batch, trigger yo'q) |
| PgBouncer | Session vs transaction vs statement pooling farqi; prepared statements muammosi (transaction mode'da) |
| Kafka | Partition/key semantikasi, at-least-once vs exactly-once, consumer group rebalancing |
| MQTT | QoS darajalari, session persistence, topic wildcards, ACL |
| Load testing | Coordinated omission xatosi, open vs closed loop load model |
| PG internals | MVCC, dead tuples, vacuum, WAL, checkpoint — Monitor aynan shularni ko'rsatadi |
