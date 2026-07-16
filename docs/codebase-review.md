# Backend-Claude — Codebase Review

**Reviewed repo:** `github.com/HighloadBackend/Backend-Claude` (module `github.com/HighloadBackend/Backend`)
**Date:** 2026-07-16
**Reviewed against:** [technical-task.md](technical-task.md), [architecture-plan.md](architecture-plan.md), [system-design-spec.md](system-design-spec.md)

## 1. Summary

Backend-Claude is a **mature, feature-rich Go monolith** implementing the messenger. It goes well beyond the v1 scope in the technical task (adds reactions, comments, polls, stickers, encryption, export, mentions, admin, and more). The architecture is a clean, textbook DDD implementation with strategic subdomain classification (core / generic / supporting). Overall quality is high; the main gaps versus our design docs are **operational** (no Kubernetes, no billing/subscription) and a few **deliberate divergences** in tech choices.

## 2. Architecture

The code uses **DDD with strategic design**, one level deeper than our plan:

```
internal/context/
  iam/                          (IAM area)
    core/auth                   — authentication (register/login, JWT)
    generic/user                — user profiles, online status
    generic/session             — device sessions
    supporting/contact          — contacts, blocking
  messaging/                    (Messaging area)
    core/chat                   — messages, reactions, read status
    generic/group               — groups/supergroups
    generic/channel             — channels, posts, comments
    supporting/media            — MinIO uploads, thumbnails, video metadata
    supporting/notification     — notification settings
    supporting/push             — FCM push queue
    supporting/sticker          — sticker packs
    supporting/encryption       — E2E key exchange
    supporting/export           — chat data export
  admin/                        — admin surface
```

Each bounded context follows the same layered layout: `domain/{entity,repository,event,service}`, `application/{command,query,dto,published}`, `infrastructure/postgres`, `interfaces/http`, plus a `bc.go` factory and a `doc.go` describing subdomain/area/responsibility. CQRS is applied consistently (read/write repo split, command vs query handlers). Cross-context calls go through explicit contracts in `internal/contract/ports` (e.g. `MemberChecker`, `UserLookup`) — no direct BC-to-BC imports. This is exactly the discipline that makes a later monolith→microservices split cheap.

**Shared kernel** (`internal/kernel/infrastructure/`) is well-factored: db (postgres/minio), kafka, mqtt, ws, redis, firebase, security/jwt, outbox, eventbus, metrics, tracing, logger, validator, response helpers, middleware.

## 3. What's implemented (34 migrations)

Beyond the 18-table core: topics, rate_limits, audit_logs, ip_rules, feature_flags, statistics, announcements, translations, site_settings, export_requests, outbox, message_reactions, channel_comments, message_status, message_mentions, user_status, polls, sticker_packs, encryption_keys, plus FTS upgrade and a user trigram index. Health probes (`/health/live`, `/health/ready` checking PG/Kafka/MQTT), Prometheus `/metrics`, graceful shutdown, the transactional **outbox pattern** for Kafka, and an **MQTT-to-WebSocket bridge** are all present.

## 4. Divergences from our design docs

These are not defects — they are choices worth recording so the docs and code agree.

| Topic | Our plan | Backend-Claude | Note |
|---|---|---|---|
| HTTP framework | chi (stdlib-compatible) | **Fiber** (fasthttp) | Faster raw HTTP, but not `net/http`-compatible; harder to reuse stdlib middleware |
| Kafka client | franz-go | **segmentio/kafka-go** | Simpler API, generally lower throughput than franz-go — worth benchmarking |
| Auth | Phone + OTP (mock) | **register / login** (username/password style, JWT) | The `auth_otp_codes` design in architecture-plan §4.2 is not implemented |
| Write path | Kafka → batch COPY consumer | Outbox → Kafka; verify the batch-COPY consumer path | Confirm messages are written via COPY, not row INSERT, before benchmarking |
| Push | FCM/APNs mock | **Firebase FCM** (real client) | Real dependency; needs credentials or a mock in CI |
| Extra deps | Minimal | Redis, OpenTelemetry, testcontainers | More capability, more surface to operate |

## 5. Strengths

- **Consistent structure.** Every BC looks identical; onboarding and code navigation are trivial.
- **Contracts over coupling.** `internal/contract/ports` keeps contexts independent.
- **Outbox pattern.** Transactional event publishing avoids the dual-write problem (DB commit + Kafka publish) — a genuinely correct choice most projects get wrong.
- **Operational readiness.** Health probes, metrics, tracing, graceful shutdown, rate limiting per endpoint.
- **Testcontainers** for integration tests (`test/integration`) — real PG in tests, not mocks.

## 6. Gaps & risks (recommendations)

1. **No Kubernetes.** Only Docker Compose exists. Addressed in [kubernetes-deployment.md](kubernetes-deployment.md) + `deploy/k8s/` manifests.
2. **No billing/subscription.** No wallet, payment, or Telegram-Premium-style subscription. Addressed in [subscription-billing-design.md](subscription-billing-design.md) + migration `035_create_billing.sql`.
3. **Test coverage is thin** relative to feature count — only `auth_test.go` and `chat_test.go` integration tests for ~13 bounded contexts. Recommend contract tests per BC.
4. **Benchmark the write path.** The core learning goal (find PG's limit) needs the Load Tester (App 2), which is not in this repo. Confirm the consumer uses `COPY`.
5. **Fiber lock-in.** If a future microservice split is planned, the Fiber handlers are not stdlib-portable; keep handlers thin so the port stays in `interfaces/http`.
6. **FCM real dependency.** Provide a mock/no-op push sender for local and CI runs to avoid needing Firebase credentials.
7. **34 migrations, some `ALTER TYPE ... ADD VALUE`.** Enum additions cannot run inside a transaction with other DDL in older PG; verify goose handles these (they appear isolated, which is correct).

## 7. Verdict

Production-grade skeleton with excellent DDD hygiene. To match the full project vision it needs three additions, all now specified in the docs: **(a) Kubernetes deployment, (b) subscription & billing context, (c) the Load Tester / benchmark harness**. Items (a) and (b) are delivered as design docs + concrete artifacts in this change; (c) remains the next implementation phase.
