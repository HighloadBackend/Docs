# Highload Messenger — Telegram-like Chat Platform

## Overview

A Telegram-like high-load chat platform. Benchmark target: 1M+ users and 50K RPS.

## Tech Stack

| Technology | Purpose |
|-------------|----------|
| Go (Golang) | Backend services |
| PostgreSQL 16 | Primary database (64 hash partitions) |
| Apache Kafka | Message queue (KRaft mode) |
| EMQX | MQTT broker (real-time messaging) |
| React | Web client + Dashboard UI |
| PgBouncer | Connection pooling |
| MinIO | S3-compatible file storage |
| Prometheus + Grafana | Monitoring |
| Docker Compose → K8s | Infrastructure |

## Applications

| # | App | Purpose | Tech |
|---|-----|----------|------|
| 1 | **Chat API** | Go monolith — auth, chat, group, channel, MQTT, Kafka, DB write | Go |
| 2 | **Load Tester** | HTTP + MQTT load test, conflict tests, failure analysis, gofakeit | Go |
| 3 | **System Monitor** | Collect PG + Kafka + MQTT metrics | Go |
| 4 | **Dashboard UI** | Benchmark results + DB metrics — real-time dashboards | React |
| 5 | **Web Client** | Minimal chat UI | React |

## Architecture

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
│  └─────────┘ └──────┘ └───────┘ └────────┘ └──────┘ │
│         │                  │                          │
│    Read │           Produce│to Kafka                  │
│    from │                  ▼                          │
│    PG   │         ┌──────────────┐                   │
│         │         │ Kafka Topics │                   │
│         │         └──────┬───────┘                   │
└─────────┼────────────────┼───────────────────────────┘
          │         consume│+ batch COPY
          ▼                ▼
   ┌────────────┐  ┌────────────┐
   │ PgBouncer  │◄─┤  Internal  │
   └─────┬──────┘  │  Consumer  │
         ▼         └────────────┘
   ┌────────────┐
   │ PostgreSQL │
   │ (64 part.) │
   └────────────┘
```

## Scaling Strategy

Thanks to DDD, the monolith → microservices transition is straightforward:

```
Monolith (now)               Microservices (when needed)
├─ auth/       ──────────►    Auth Service
├─ user/       ──────────►    User Service
├─ chat/       ──────────►    Chat Service
├─ group/      ──────────►    Group Service
├─ channel/    ──────────►    Channel Service
└─ kafka/      ──────────►    DB Writer Service
```

## Docs

- [DB Schema Design](db-schema-design.md)
- [System Design Spec](docs/system-design-spec.md)
- [Architecture Plan (learning doc)](docs/architecture-plan.md)
- [Technical Task (feature specification)](docs/technical-task.md)
- [Codebase Review (Backend-Claude)](docs/codebase-review.md)
- [Subscription & Billing Design](docs/subscription-billing-design.md)
- [Kubernetes Deployment](docs/kubernetes-deployment.md)
