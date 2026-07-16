# Kubernetes Deployment

**Date:** 2026-07-16
**Applies to:** the Backend-Claude Chat API + its infrastructure
**Manifests:** `Backend-Claude/deploy/k8s/` (apply with `kubectl apply -k deploy/k8s`)

This document explains how the messenger runs on Kubernetes and why each resource is shaped the way it is. It is the K8s counterpart to the Docker Compose setup — same services, but with health-gated rollouts, horizontal autoscaling for the stateless app, and persistent volumes for stateful infra.

---

## 1. Topology

```
                      ┌──────────────┐
   Internet ──Ingress─►  chat-api    │  Deployment (stateless, N replicas, HPA)
                      │  :8080       │  probes: /health/live, /health/ready
                      └──────┬───────┘  reads config.yml (ConfigMap) + secrets (Secret)
                             │
        ┌──────────┬─────────┼──────────┬──────────┬──────────┐
        ▼          ▼         ▼          ▼          ▼          ▼
   ┌─────────┐ ┌────────┐ ┌───────┐ ┌───────┐ ┌───────┐ ┌────────┐
   │pgbouncer│ │ kafka  │ │ emqx  │ │ redis │ │ minio │ │postgres│
   │ Deploy  │ │ STS+PVC│ │STS+PVC│ │ Deploy│ │STS+PVC│ │ STS+PVC│
   └────┬────┘ └────────┘ └───────┘ └───────┘ └───────┘ └───┬────┘
        └──────────────────────────────────────────────────┘
                     pgbouncer → postgres

   billing-renewal — CronJob (daily): renew/expire subscriptions
```

**Principle:** the **Chat API is stateless** (all state is in PG/Kafka/EMQX/Redis/MinIO), so it scales horizontally with a `Deployment` + `HorizontalPodAutoscaler`. Everything stateful is a `StatefulSet` with a `PersistentVolumeClaim` and a headless `Service` for stable network identity.

---

## 2. Resources

| File | Kind | Notes |
|---|---|---|
| `00-namespace.yaml` | Namespace | `messenger` |
| `01-secrets.example.yaml` | Secret (template) | DB password, JWT secret, MQTT/MinIO creds — **do not commit real values** |
| `02-configmap.yaml` | ConfigMap | the app's `config.yml` (hosts point at in-cluster services) |
| `10-postgres.yaml` | StatefulSet + Service | PG 16, PVC, `pg_isready` probes |
| `11-pgbouncer.yaml` | Deployment + Service | transaction pooling, 2 replicas |
| `12-kafka.yaml` | StatefulSet + Service | KRaft mode, PVC |
| `13-emqx.yaml` | StatefulSet + Service | MQTT 1883 + WS 8083 + dashboard 18083 |
| `14-redis.yaml` | Deployment + Service | cache + presence |
| `15-minio.yaml` | StatefulSet + Service | S3 storage, PVC |
| `20-chat-api.yaml` | Deployment + Service + HPA | probes, resources, rolling update |
| `21-billing-renewal-cronjob.yaml` | CronJob | subscription renewal/expiry (see [billing design §5.3](subscription-billing-design.md#5-flows)) |
| `kustomization.yaml` | Kustomize | ties everything together |

---

## 3. Chat API — the important one

Key decisions in `20-chat-api.yaml`:

- **Probes drive safe rollouts.** `readinessProbe: /health/ready` (checks PG, Kafka, MQTT) — a pod receives traffic only when its dependencies are reachable. `livenessProbe: /health/live` restarts a wedged pod. A `startupProbe` gives slow first-boot (migrations, connection warmup) time before liveness kicks in.
- **HPA on CPU (start simple).** `minReplicas: 3, maxReplicas: 20`, target 70% CPU. For a messenger, a custom metric (Kafka consumer lag or RPS) is a better signal — noted as a follow-up once the Prometheus Adapter is wired.
- **Resource requests/limits** set so the scheduler can bin-pack and the HPA has a CPU baseline. Requests = guaranteed floor; limits = ceiling.
- **RollingUpdate** with `maxUnavailable: 0, maxSurge: 1` — zero-downtime deploys; new pods must pass readiness before old ones drain.
- **Config via ConfigMap, secrets via Secret** — the same binary runs everywhere; only the mounted config differs. JWT keys are mounted from a Secret as files (the app expects `certs/jwt-*.pem`).
- **PodDisruptionBudget** (`minAvailable: 2`) keeps the service up during node drains.

---

## 4. Stateful infra notes

- **PostgreSQL** as a single-replica StatefulSet is the learning setup (matches "PgBouncer is a SPOF" from [architecture-plan §6](architecture-plan.md#6-failure-modes--what-can-break-and-what-happens)). Production would use an operator (CloudNativePG / Zalando) for HA + replicas.
- **PgBouncer** runs as a 2-replica Deployment (stateless pooler) in front of the PG service — removing the single-pooler SPOF.
- **Kafka** in KRaft mode (no ZooKeeper); one broker for learning, `replication.factor=1`. Production: 3 brokers, RF=3.
- **EMQX** single node; for 1M connections use the EMQX cluster (StatefulSet with the EMQX Operator).
- **PVCs** use the default StorageClass; set one explicitly in production.

---

## 5. How to deploy

```bash
# 1. Create real secrets (never commit them)
cp deploy/k8s/01-secrets.example.yaml /tmp/secrets.yaml
#   edit /tmp/secrets.yaml with real values, then:
kubectl apply -f /tmp/secrets.yaml

# 2. Build & push the image (CI already pushes to GHCR on main)
#    ghcr.io/highloadbackend/backend:latest

# 3. Apply everything else
kubectl apply -k deploy/k8s

# 4. Watch rollout
kubectl -n messenger rollout status deploy/chat-api
kubectl -n messenger get pods

# 5. Port-forward for a smoke test
kubectl -n messenger port-forward svc/chat-api 8080:8080
curl localhost:8080/health/ready
```

Migrations run automatically on Chat API startup via goose (per the repo README), so no separate migration Job is required — though a pre-deploy `Job` is the cleaner production pattern (noted as a follow-up).

---

## 6. Follow-ups (production hardening)

1. Custom-metric HPA (Kafka lag / RPS) via Prometheus Adapter.
2. Postgres HA via an operator + read replicas (maps to [scaling ladder step 2](architecture-plan.md#8-scaling-ladder--what-to-do-when-we-hit-pgs-limit)).
3. Kafka 3-broker cluster, RF=3; EMQX cluster for 1M connections.
4. NetworkPolicies (only chat-api may reach PG/Kafka/etc.).
5. Separate migration `Job` gated before the chat-api rollout.
6. Secrets via External Secrets Operator / Vault, not raw `Secret` objects.
7. ServiceMonitor for Prometheus Operator scraping `/metrics`.
