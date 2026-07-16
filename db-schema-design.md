# Highload Messenger — PostgreSQL Database Schema Design

## Context

Database architecture for the Highload Messenger project. It supports private chats, groups, supergroups, and channels. This document covers the SQL schema only — no application code.

## Requirements

- **Chat types:** Private, Group, Supergroup, Channel
- **Features:** Messages, reply, forward, media attachments, read status, pinned messages, threads, message editing/deletion
- **Invite system:** Invite link + direct add, join requests
- **Push notifications:** FCM/APNs, per-chat notification preferences
- **Auth:** User sessions, device management
- **Search:** Full-text search on messages
- **ID format:** UUID
- **No JSONB** — all data lives in dedicated columns/tables

## Database: PostgreSQL

---

## 1. ENUM Types

```sql
CREATE TYPE chat_type AS ENUM ('private', 'group', 'supergroup', 'channel');

CREATE TYPE member_role AS ENUM ('owner', 'admin', 'member', 'restricted', 'banned');

CREATE TYPE message_content_type AS ENUM (
    'text', 'photo', 'video', 'voice', 'audio',
    'document', 'sticker', 'animation', 'contact',
    'location', 'system'
);

CREATE TYPE attachment_type AS ENUM (
    'photo', 'video', 'voice', 'audio',
    'document', 'sticker', 'animation'
);

CREATE TYPE invite_type AS ENUM ('link', 'direct_add');

CREATE TYPE notification_action AS ENUM ('all', 'mentions_only', 'muted');

CREATE TYPE device_platform AS ENUM ('ios', 'android', 'web', 'desktop');
```

---

## 2. Users, Sessions, Contacts

```sql
CREATE TABLE users (
    id              UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    phone_number    VARCHAR(20)  NOT NULL UNIQUE,
    username        VARCHAR(64)  UNIQUE,
    display_name    VARCHAR(128) NOT NULL,
    bio             VARCHAR(512),
    avatar_file_id  UUID,
    last_seen_at    TIMESTAMPTZ,
    is_bot          BOOLEAN      NOT NULL DEFAULT FALSE,
    is_premium      BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    deleted_at      TIMESTAMPTZ
);

CREATE TABLE sessions (
    id              UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID            NOT NULL REFERENCES users(id),
    device_platform device_platform NOT NULL,
    device_name     VARCHAR(128)    NOT NULL,
    app_version     VARCHAR(32),
    os_version      VARCHAR(64),
    ip_address      INET,
    auth_token_hash BYTEA           NOT NULL,
    push_token      VARCHAR(512),
    last_active_at  TIMESTAMPTZ     NOT NULL DEFAULT now(),
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ     NOT NULL
);

CREATE TABLE user_contacts (
    owner_id        UUID        NOT NULL REFERENCES users(id),
    contact_id      UUID        NOT NULL REFERENCES users(id),
    custom_name     VARCHAR(128),
    is_blocked      BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (owner_id, contact_id)
);
```

Note: `users.is_premium` is the flag driven by the [Subscription & Billing](docs/subscription-billing-design.md) context.

---

## 3. Chats

```sql
CREATE TABLE chats (
    id              UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    type            chat_type    NOT NULL,
    title           VARCHAR(256),
    description     VARCHAR(2048),
    avatar_file_id  UUID,
    invite_link     VARCHAR(128) UNIQUE,
    is_verified     BOOLEAN      NOT NULL DEFAULT FALSE,
    max_members     INT,
    slow_mode_secs  INT          DEFAULT 0,
    last_message_id UUID,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    deleted_at      TIMESTAMPTZ
);

CREATE TABLE chat_default_permissions (
    chat_id             UUID    PRIMARY KEY REFERENCES chats(id),
    can_send_messages   BOOLEAN NOT NULL DEFAULT TRUE,
    can_send_media      BOOLEAN NOT NULL DEFAULT TRUE,
    can_send_polls      BOOLEAN NOT NULL DEFAULT FALSE,
    can_add_members     BOOLEAN NOT NULL DEFAULT TRUE,
    can_pin_messages    BOOLEAN NOT NULL DEFAULT FALSE,
    can_change_info     BOOLEAN NOT NULL DEFAULT FALSE,
    can_invite_via_link BOOLEAN NOT NULL DEFAULT TRUE
);
```

---

## 4. Chat Members & Permissions

```sql
CREATE TABLE chat_members (
    chat_id         UUID        NOT NULL REFERENCES chats(id),
    user_id         UUID        NOT NULL REFERENCES users(id),
    role            member_role NOT NULL DEFAULT 'member',
    custom_title    VARCHAR(64),
    joined_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    left_at         TIMESTAMPTZ,
    PRIMARY KEY (chat_id, user_id)
);

CREATE TABLE chat_member_permissions (
    chat_id             UUID    NOT NULL,
    user_id             UUID    NOT NULL,
    can_send_messages   BOOLEAN,
    can_send_media      BOOLEAN,
    can_send_polls      BOOLEAN,
    can_add_members     BOOLEAN,
    can_pin_messages    BOOLEAN,
    can_change_info     BOOLEAN,
    can_invite_via_link BOOLEAN,
    PRIMARY KEY (chat_id, user_id),
    FOREIGN KEY (chat_id, user_id) REFERENCES chat_members(chat_id, user_id)
);
```

---

## 5. Invite System

```sql
CREATE TABLE chat_invites (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    chat_id           UUID        NOT NULL REFERENCES chats(id),
    created_by        UUID        NOT NULL REFERENCES users(id),
    invite_code       VARCHAR(64) NOT NULL UNIQUE,
    name              VARCHAR(128),
    max_uses          INT,
    use_count         INT         NOT NULL DEFAULT 0,
    requires_approval BOOLEAN     NOT NULL DEFAULT FALSE,
    expires_at        TIMESTAMPTZ,
    is_revoked        BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE chat_join_requests (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    chat_id         UUID        NOT NULL REFERENCES chats(id),
    user_id         UUID        NOT NULL REFERENCES users(id),
    invite_id       UUID        REFERENCES chat_invites(id),
    message         VARCHAR(256),
    status          VARCHAR(16) NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'approved', 'rejected')),
    reviewed_by     UUID        REFERENCES users(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    reviewed_at     TIMESTAMPTZ,
    UNIQUE (chat_id, user_id, status)
);

CREATE TABLE chat_member_actions (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    chat_id         UUID        NOT NULL REFERENCES chats(id),
    actor_id        UUID        NOT NULL REFERENCES users(id),
    target_id       UUID        NOT NULL REFERENCES users(id),
    action          VARCHAR(32) NOT NULL
                    CHECK (action IN ('added', 'removed', 'promoted', 'demoted', 'banned', 'unbanned')),
    invite_type     invite_type,
    invite_id       UUID        REFERENCES chat_invites(id),
    old_role        member_role,
    new_role        member_role,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

---

## 6. Pinned Messages

```sql
CREATE TABLE pinned_messages (
    chat_id         UUID        NOT NULL REFERENCES chats(id),
    message_id      UUID        NOT NULL,
    pinned_by       UUID        NOT NULL REFERENCES users(id),
    sort_order      SMALLINT    NOT NULL DEFAULT 0,
    pinned_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chat_id, message_id)
);
```

---

## 7. Messages (Hash Partitioned)

Messages is the largest table. It is HASH-partitioned by `chat_id`, so all messages of one chat live in a single partition.

```sql
CREATE TABLE messages (
    id              UUID        DEFAULT gen_random_uuid(),
    chat_id         UUID        NOT NULL,
    sender_id       UUID,
    content_type    message_content_type NOT NULL DEFAULT 'text',
    text_content    TEXT,

    -- Reply / thread
    reply_to_id     UUID,
    thread_root_id  UUID,
    thread_reply_count INT      DEFAULT 0,

    -- Forwarding
    forwarded_from_chat_id     UUID,
    forwarded_from_message_id  UUID,
    forwarded_from_sender_id   UUID,
    forwarded_from_sender_name VARCHAR(128),
    forwarded_at               TIMESTAMPTZ,

    -- Edit / delete
    is_edited       BOOLEAN     NOT NULL DEFAULT FALSE,
    edited_at       TIMESTAMPTZ,
    deleted_at      TIMESTAMPTZ,

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (chat_id, id)
) PARTITION BY HASH (chat_id);

-- Create 64 hash partitions
DO $$
BEGIN
    FOR i IN 0..63 LOOP
        EXECUTE format(
            'CREATE TABLE messages_p%s PARTITION OF messages
             FOR VALUES WITH (MODULUS 64, REMAINDER %s)',
            i, i
        );
    END LOOP;
END $$;
```

**Why HASH partitioning?**
- The most common query — "the last N messages in chat X" — scans only 1 partition.
- With RANGE by time, one chat's messages would spread across many partitions.
- 64 partitions is a good balance: not too few (hot partition), not too many (planner overhead).

**Note on FKs:** PostgreSQL (up to PG 16) does not support FKs referencing a partitioned table. `chat_id` and `sender_id` FKs are enforced at the application layer.

---

## 8. Media & Attachments

```sql
CREATE TABLE media_files (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    uploader_id     UUID        NOT NULL REFERENCES users(id),
    sha256_hash     BYTEA       NOT NULL,
    file_size       BIGINT      NOT NULL,
    mime_type       VARCHAR(128) NOT NULL,
    storage_path    VARCHAR(512) NOT NULL,
    thumbnail_path  VARCHAR(512),
    width           INT,
    height          INT,
    duration_secs   INT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX idx_media_files_hash ON media_files (sha256_hash);

CREATE TABLE message_attachments (
    id              UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id      UUID            NOT NULL,
    chat_id         UUID            NOT NULL,
    attachment_type attachment_type  NOT NULL,
    file_id         UUID            NOT NULL REFERENCES media_files(id),
    sort_order      SMALLINT        NOT NULL DEFAULT 0,
    caption         TEXT,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT now()
);
```

---

## 9. Read Receipts

```sql
CREATE TABLE read_receipts (
    user_id              UUID        NOT NULL REFERENCES users(id),
    chat_id              UUID        NOT NULL REFERENCES chats(id),
    last_read_message_id UUID        NOT NULL,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, chat_id)
);
```

**Computing unread count:**
```sql
SELECT count(*) FROM messages
WHERE chat_id = $1 AND created_at > (
    SELECT updated_at FROM read_receipts WHERE user_id = $2 AND chat_id = $1
) AND deleted_at IS NULL;
```

---

## 10. Notifications & Push

```sql
CREATE TABLE chat_notification_settings (
    user_id         UUID                NOT NULL REFERENCES users(id),
    chat_id         UUID                NOT NULL REFERENCES chats(id),
    action          notification_action NOT NULL DEFAULT 'all',
    mute_until      TIMESTAMPTZ,
    sound_enabled   BOOLEAN             NOT NULL DEFAULT TRUE,
    show_preview    BOOLEAN             NOT NULL DEFAULT TRUE,
    PRIMARY KEY (user_id, chat_id)
);

CREATE TABLE push_notifications (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    recipient_id      UUID        NOT NULL REFERENCES users(id),
    chat_id           UUID        NOT NULL REFERENCES chats(id),
    message_id        UUID,
    title             VARCHAR(256) NOT NULL,
    body              VARCHAR(1024) NOT NULL,
    notification_type VARCHAR(32) NOT NULL
                      CHECK (notification_type IN (
                          'new_message', 'mention', 'reply',
                          'invite', 'join_request',
                          'added_to_chat', 'removed_from_chat'
                      )),
    is_sent           BOOLEAN     NOT NULL DEFAULT FALSE,
    sent_at           TIMESTAMPTZ,
    failed_reason     VARCHAR(256),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE push_tokens (
    id              UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID            NOT NULL REFERENCES users(id),
    session_id      UUID            NOT NULL REFERENCES sessions(id),
    platform        device_platform NOT NULL,
    token           VARCHAR(512)    NOT NULL,
    is_active       BOOLEAN         NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ     NOT NULL DEFAULT now(),
    UNIQUE (user_id, token)
);
```

---

## 11. Indexes

```sql
-- Users
CREATE INDEX idx_users_username      ON users (username) WHERE username IS NOT NULL;
CREATE INDEX idx_users_phone         ON users (phone_number);

-- Sessions
CREATE INDEX idx_sessions_user       ON sessions (user_id, last_active_at DESC);
CREATE INDEX idx_sessions_expiry     ON sessions (expires_at) WHERE expires_at < now();

-- Contacts
CREATE INDEX idx_contacts_reverse    ON user_contacts (contact_id, owner_id) WHERE is_blocked = FALSE;

-- Chats
CREATE INDEX idx_chats_type          ON chats (type);
CREATE INDEX idx_chats_invite        ON chats (invite_link) WHERE invite_link IS NOT NULL;

-- Chat members
CREATE INDEX idx_chat_members_user   ON chat_members (user_id, chat_id) WHERE left_at IS NULL;
CREATE INDEX idx_chat_members_chat   ON chat_members (chat_id, role) WHERE left_at IS NULL;

-- Invites
CREATE INDEX idx_invites_chat        ON chat_invites (chat_id) WHERE is_revoked = FALSE;

-- Join requests
CREATE INDEX idx_join_requests_pending ON chat_join_requests (chat_id, status) WHERE status = 'pending';

-- Messages
CREATE INDEX idx_messages_thread       ON messages (chat_id, thread_root_id, id) WHERE thread_root_id IS NOT NULL;
CREATE INDEX idx_messages_not_deleted  ON messages (chat_id, id) WHERE deleted_at IS NULL;
CREATE INDEX idx_messages_sender       ON messages (sender_id, created_at DESC);
CREATE INDEX idx_messages_fts          ON messages USING GIN (to_tsvector('simple', coalesce(text_content, '')));

-- Attachments
CREATE INDEX idx_msg_attachments_msg   ON message_attachments (chat_id, message_id);

-- Read receipts
CREATE INDEX idx_read_receipts_chat    ON read_receipts (chat_id, last_read_message_id DESC);

-- Push notifications
CREATE INDEX idx_push_unsent           ON push_notifications (is_sent, created_at) WHERE is_sent = FALSE;
CREATE INDEX idx_push_recipient        ON push_notifications (recipient_id, created_at DESC);

-- Push tokens
CREATE INDEX idx_push_tokens_user      ON push_tokens (user_id) WHERE is_active = TRUE;
```

---

## 12. ERD (Entity Relationships)

```
users 1──M chat_members M──1 chats
users 1──M messages
users 1──M read_receipts
users 1──M media_files (uploader)
users 1──M sessions
users 1──M push_tokens
users 1──M push_notifications (recipient)
users M──M users (via user_contacts)

chats  1──M messages
chats  1──M chat_members
chats  1──1 chat_default_permissions
chats  1──M chat_invites
chats  1──M chat_join_requests
chats  1──M chat_member_actions
chats  1──M pinned_messages
chats  1──M read_receipts
chats  1──M chat_notification_settings

chat_members 1──1 chat_member_permissions

messages 1──M message_attachments
messages 1──1 messages (reply_to_id — self-ref)
messages 1──M messages (thread_root_id — self-ref)

message_attachments M──1 media_files
```

---

## 13. Table Summary

| # | Table | Purpose |
|---|-------|---------|
| 1 | `users` | Users |
| 2 | `sessions` | Device sessions |
| 3 | `user_contacts` | Contacts / blocking |
| 4 | `chats` | All chat types (private, group, supergroup, channel) |
| 5 | `chat_default_permissions` | Default permissions per chat |
| 6 | `chat_members` | Chat members |
| 7 | `chat_member_permissions` | Per-member permission overrides |
| 8 | `chat_invites` | Invite links |
| 9 | `chat_join_requests` | Join requests |
| 10 | `chat_member_actions` | Who added/removed whom (log) |
| 11 | `pinned_messages` | Pinned messages |
| 12 | `messages` | Messages (64 hash partitions) |
| 13 | `media_files` | File registry (S3/MinIO) |
| 14 | `message_attachments` | Files attached to messages |
| 15 | `read_receipts` | Read cursor |
| 16 | `chat_notification_settings` | Per-chat notification settings |
| 17 | `push_notifications` | Push notification queue |
| 18 | `push_tokens` | Device push tokens |

**Total: 18 tables, 11 ENUMs, 64 message partitions** (core schema).

Billing/subscription tables are defined separately in [Subscription & Billing Design](docs/subscription-billing-design.md).

---

## Migration File Structure

```
migrations/
  001_create_enums.sql
  002_create_users_sessions_contacts.sql
  003_create_chats_permissions.sql
  004_create_chat_members.sql
  005_create_invite_system.sql
  006_create_pinned_messages.sql
  007_create_messages_partitioned.sql
  008_create_media_attachments.sql
  009_create_read_receipts.sql
  010_create_notifications_push.sql
  011_create_indexes.sql
  ...
  035_create_billing.sql   -- subscription & billing (see design doc)
```
