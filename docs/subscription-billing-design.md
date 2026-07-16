# Subscription & Billing Design

**Date:** 2026-07-16
**Adds:** account wallet (balance top-up), a **fake payment provider**, and paid **subscriptions** (Telegram-Premium style)
**Fits into:** the Backend-Claude DDD codebase as a new **Billing** area (see [codebase review](codebase-review.md))

---

## 1. Goal & Scope

Let a user **top up an in-app wallet** through a **simulated payment provider**, then **buy a subscription** (Premium) using that balance. A subscription grants feature entitlements (larger uploads, more pinned chats, etc.) and flips the existing `users.is_premium` flag while active.

**In scope (v1):**
- Wallet with a balance ledger (double-entry style, auditable)
- Fake payment provider: create a payment intent, simulate success/failure/pending, webhook callback with signature
- Subscription plans, purchase, auto-renew, cancel, expiry
- Feature entitlements derived from the active plan
- Idempotency and the race conditions that money always brings

**Out of scope (v1):** real PSP integration (Stripe/PayPal), taxes/invoices/VAT, refunds beyond a simple credit, multi-currency FX, proration on plan switch (documented as a later step).

---

## 2. Domain Model — a new "Billing" area

Following the repo's strategic classification, Billing is its own **area** with three bounded contexts:

```
internal/context/billing/
  core/subscription        — plans, subscriptions, entitlements   (the money-making core)
  generic/wallet           — balance, ledger entries, top-ups     (reusable accounting)
  supporting/payment       — payment intents, fake provider, webhooks (integration edge)
```

Why this split:
- **subscription** is *core* — it is the reason billing exists; entitlement rules are the valuable domain logic.
- **wallet** is *generic* — a balance + ledger is a standard, reusable accounting building block.
- **payment** is *supporting* — it adapts to an external provider; swapping the fake provider for a real PSP touches only this context.

Cross-context contracts (in `internal/contract/ports`, matching the existing `MemberChecker`/`UserLookup` pattern):
- `WalletCredit(userID, amount, reason, refID)` — payment context calls this on a successful charge.
- `WalletDebit(userID, amount, reason, refID)` — subscription context calls this to charge for a plan.
- `EntitlementChecker.IsPremium(userID)` / `Limit(userID, key)` — other contexts (media, chat) call this to gate features.

---

## 3. State Machines

### 3.1 Payment intent

```
created ──► pending ──► succeeded
   │           │
   │           └──► failed
   └──► canceled
(terminal: succeeded, failed, canceled — never re-transition)
```

### 3.2 Subscription

```
                 buy (debit ok)
  (none) ─────────────────────► active ──renew(debit ok)──► active
                                  │  │
                    cancel        │  └──renew(debit fail)──► past_due ──grace(3d)──► expired
                                  ▼
                              canceled(at period end) ──period end──► expired
```

- `active` sets `users.is_premium = TRUE`.
- `expired` / `canceled`-and-elapsed set `users.is_premium = FALSE`.
- `past_due` keeps premium during a 3-day grace window, then expires.

---

## 4. Schema

Full DDL lives in `Backend-Claude/migration/postgres/035_create_billing.sql`. Overview:

```sql
CREATE TYPE payment_status  AS ENUM ('created','pending','succeeded','failed','canceled');
CREATE TYPE ledger_entry_type AS ENUM ('topup','purchase','refund','adjustment');
CREATE TYPE subscription_status AS ENUM ('active','past_due','canceled','expired');
CREATE TYPE billing_interval AS ENUM ('monthly','yearly');

-- WALLET: one row per user, plus an append-only ledger
CREATE TABLE wallets (
    user_id       UUID PRIMARY KEY REFERENCES users(id),
    balance_minor BIGINT NOT NULL DEFAULT 0,          -- integer minor units (tiyin/cents), never float
    currency      CHAR(3) NOT NULL DEFAULT 'USD',
    version       BIGINT NOT NULL DEFAULT 0,           -- optimistic lock
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (balance_minor >= 0)                         -- can never go negative
);

CREATE TABLE wallet_ledger (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id        UUID NOT NULL REFERENCES users(id),
    entry_type     ledger_entry_type NOT NULL,
    amount_minor   BIGINT NOT NULL,                    -- signed: + credit, - debit
    balance_after  BIGINT NOT NULL,                    -- snapshot for audit
    reference_type VARCHAR(32),                        -- 'payment' | 'subscription'
    reference_id   UUID,
    idempotency_key VARCHAR(80),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (idempotency_key)                           -- dedup credits/debits
);

-- PAYMENT: intents charged via the fake provider
CREATE TABLE payment_intents (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID NOT NULL REFERENCES users(id),
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    status          payment_status NOT NULL DEFAULT 'created',
    provider        VARCHAR(32) NOT NULL DEFAULT 'fake',
    provider_ref    VARCHAR(128),                      -- id returned by the provider
    idempotency_key VARCHAR(80) NOT NULL,
    failure_reason  VARCHAR(256),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, idempotency_key)
);

CREATE TABLE payment_webhook_events (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_ref  VARCHAR(128) NOT NULL,
    event_type    VARCHAR(48) NOT NULL,                -- payment.succeeded | payment.failed
    signature     VARCHAR(128) NOT NULL,
    processed_at  TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider_ref, event_type)                  -- webhook dedup (at-least-once)
);

-- SUBSCRIPTION: catalog + per-user subscription
CREATE TABLE subscription_plans (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code          VARCHAR(32) NOT NULL UNIQUE,         -- 'premium'
    name          VARCHAR(64) NOT NULL,
    interval      billing_interval NOT NULL,
    price_minor   BIGINT NOT NULL,
    currency      CHAR(3) NOT NULL DEFAULT 'USD',
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE plan_entitlements (
    plan_id       UUID NOT NULL REFERENCES subscription_plans(id) ON DELETE CASCADE,
    feature_key   VARCHAR(48) NOT NULL,                -- 'max_upload_mb','max_pinned_chats',...
    limit_value   BIGINT NOT NULL,
    PRIMARY KEY (plan_id, feature_key)
);

CREATE TABLE subscriptions (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id              UUID NOT NULL REFERENCES users(id),
    plan_id              UUID NOT NULL REFERENCES subscription_plans(id),
    status               subscription_status NOT NULL DEFAULT 'active',
    auto_renew           BOOLEAN NOT NULL DEFAULT TRUE,
    current_period_start TIMESTAMPTZ NOT NULL DEFAULT now(),
    current_period_end   TIMESTAMPTZ NOT NULL,
    canceled_at          TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Only one active/past_due subscription per user:
CREATE UNIQUE INDEX idx_one_live_sub_per_user
    ON subscriptions (user_id) WHERE status IN ('active','past_due');
```

**Why integer minor units, not `NUMERIC`/float:** money as `BIGINT` tiyin/cents is exact, fast, and free of rounding surprises. Formatting to a decimal happens only at the presentation edge.

---

## 5. Flows

### 5.1 Top up the wallet

```
1. POST /api/v1/billing/topups  { amount_minor, idempotency_key }
   → subscription-free: payment context creates a payment_intent (status=created)
   → calls fake provider .Charge(intent) → returns provider_ref, status=pending
   → 202 { intent_id, provider_ref, status:"pending" }

2. Fake provider "processes" (async, configurable delay + outcome), then POSTs a webhook:
   POST /api/v1/billing/webhooks/fake
   { provider_ref, event_type:"payment.succeeded", signature }

3. Webhook handler:
   - verify HMAC signature (shared secret)         → reject if bad (401)
   - INSERT payment_webhook_events ON CONFLICT DO NOTHING  → dedup (at-least-once)
   - if newly inserted: mark intent succeeded, then WalletCredit(user, amount, 'topup', intent_id)
     in ONE transaction (intent update + ledger insert + wallet balance update)
   - publish Kafka: billing.wallet.credited
```

### 5.2 Buy a subscription

```
POST /api/v1/billing/subscriptions  { plan_code:"premium", idempotency_key }
Transaction:
  1. SELECT plan (active) ; compute price
  2. WalletDebit(user, price, 'purchase', sub_id) —
       UPDATE wallets SET balance_minor = balance_minor - $price, version = version+1
       WHERE user_id=$1 AND balance_minor >= $price          -- atomic, no negative balance
       → 0 rows? → 402 Payment Required (insufficient funds)
  3. INSERT wallet_ledger (purchase, -price, idempotency_key)   -- unique key dedups retries
  4. INSERT subscriptions (active, period = now .. now+interval)  -- unique live-sub index
  5. UPDATE users SET is_premium = TRUE
  6. publish Kafka: billing.subscription.activated
Response 201 { subscription_id, current_period_end }
```

### 5.3 Renewal & expiry (scheduled worker)

A periodic job (cron/K8s CronJob) scans subscriptions whose `current_period_end < now()`:
- `auto_renew = true` → attempt `WalletDebit(price)`. Success → extend period, stay `active`. Failure → `past_due` (+3-day grace), retry daily; grace elapsed → `expired`, `is_premium = FALSE`.
- `auto_renew = false` → `expired`, `is_premium = FALSE`.

---

## 6. The Fake Payment Provider

A small in-process (or sidecar) component that mimics a PSP so the whole billing flow is exercisable without real money.

**Behavior (config-driven):**
- `Charge(intent)` returns `provider_ref` and `pending` immediately.
- After a configurable delay, it fires a signed webhook with an outcome chosen by rules:
  - default: 90% `succeeded`, 8% `failed`, 2% stays `pending` (to test timeouts/reconciliation).
  - **Test hooks:** a magic `amount_minor` forces an outcome — e.g. `...13` → always fail, `...07` → always pending. Lets the Load Tester drive deterministic conflict scenarios.
- Webhooks are **HMAC-signed** with a shared secret; the handler verifies before trusting. Webhooks are **at-least-once** — the handler must be idempotent (that's what `payment_webhook_events` UNIQUE is for).

This mirrors real PSP semantics (async settlement, signed webhooks, retries) so that swapping in Stripe later changes only the `payment` supporting context.

---

## 7. Consistency & Race Conditions (money edition)

New conflict scenarios for the Load Tester (extends spec §5.4):

| # | Scenario | Mechanism |
|---|---|---|
| B1 | Double top-up (same idempotency_key) | `payment_intents (user_id, idempotency_key)` UNIQUE + `wallet_ledger.idempotency_key` UNIQUE → exactly one credit |
| B2 | Webhook delivered twice | `payment_webhook_events (provider_ref, event_type)` UNIQUE, `ON CONFLICT DO NOTHING` → processed once |
| B3 | Concurrent purchases draining balance | Atomic `UPDATE ... WHERE balance_minor >= price` → the loser gets 0 rows → 402; balance never negative (also enforced by `CHECK`) |
| B4 | Buy two subscriptions at once | `idx_one_live_sub_per_user` partial unique index → second insert fails |
| B5 | Renewal worker + manual cancel race | Row-level lock on the subscription during state transition; idempotent by `current_period_end` guard |
| B6 | Credit + debit interleave | Ledger is append-only; `balance_after` snapshot + wallet `version` optimistic lock detect lost updates |

The hierarchy from [architecture-plan §5](architecture-plan.md#5-consistency-and-transactions--analysis-of-conflict-scenarios) applies directly: **storage constraint → atomic conditional update → explicit lock**, and never trust an app-level "check balance then debit."

---

## 8. Feature Entitlements (gating)

`plan_entitlements` maps feature keys to limits. Other contexts read them through `EntitlementChecker`:

| feature_key | Free | Premium |
|---|---|---|
| `max_upload_mb` | 50 | 2000 |
| `max_pinned_chats` | 5 | 100 |
| `max_channels_owned` | 10 | 1000 |
| `can_use_stickers_premium` | 0 | 1 |

Example: the media context checks `EntitlementChecker.Limit(userID, "max_upload_mb")` before accepting an upload. Entitlements are cached in Redis (short TTL) and invalidated on `billing.subscription.activated` / `.expired` events — reusing the existing Kafka + Redis machinery.

---

## 9. HTTP API surface

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/v1/billing/wallet` | Balance + recent ledger |
| POST | `/api/v1/billing/topups` | Start a wallet top-up (idempotent) |
| POST | `/api/v1/billing/webhooks/fake` | Provider webhook (HMAC-verified, public) |
| GET | `/api/v1/billing/plans` | List active plans + entitlements |
| POST | `/api/v1/billing/subscriptions` | Buy/activate a subscription (idempotent) |
| GET | `/api/v1/billing/subscriptions/me` | Current subscription + status |
| POST | `/api/v1/billing/subscriptions/me/cancel` | Cancel auto-renew (stays active until period end) |

## 10. Kafka events (new topics)

```
billing.wallet.credited        { user_id, amount_minor, ledger_id }
billing.wallet.debited         { user_id, amount_minor, ledger_id }
billing.subscription.activated { user_id, plan_code, period_end }
billing.subscription.expired   { user_id }
```

Published via the existing **outbox pattern** so the DB commit and the event publish are atomic (no dual-write).

## 11. Implementation checklist (next phase)

1. Migration `035_create_billing.sql` (done — see repo).
2. `internal/context/billing/{core/subscription, generic/wallet, supporting/payment}` — mirror the `sticker` BC layout (`bc.go`, `doc.go`, command/query, postgres repos, http handler/routes).
3. Add the three port contracts to `internal/contract/ports` and wire adapters in `internal/app/ddd_bootstrap.go`.
4. Fake provider under `internal/kernel/infrastructure/payment/fake` (or a tiny sidecar) + config for outcome rates and webhook secret.
5. Renewal worker (goroutine + ticker, or a K8s CronJob calling an internal endpoint).
6. Entitlement checks in media/chat contexts via `EntitlementChecker`.
7. Load Tester scenarios B1–B6.
