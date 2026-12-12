-- PostgreSQL: чаты, участники, ключи идемпотентности.
-- Используется Message Service (связи 8a, 8b) и Chat Service (связь 6a).
-- СУБД: PostgreSQL 16, synchronous_commit = on, потоковая репликация в 2 зоны.

-- Чаты. Хранит метаданные личных и групповых чатов.
CREATE TABLE chats (
    chat_id      UUID PRIMARY KEY,
    type         TEXT NOT NULL CHECK (type IN ('personal', 'group')),
    title        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Участники чатов. Запрос 8a: проверка членства отправителя перед записью сообщения.
-- Индекс по (chat_id, user_id) - для проверки членства; по user_id - для списка чатов пользователя.
CREATE TABLE chat_members (
    chat_id      UUID NOT NULL REFERENCES chats(chat_id) ON DELETE CASCADE,
    user_id      UUID NOT NULL,
    role         TEXT NOT NULL DEFAULT 'member' CHECK (role IN ('owner', 'admin', 'member')),
    joined_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chat_id, user_id)
);
CREATE INDEX chat_members_user_idx ON chat_members (user_id);

-- Ключи идемпотентности для SendMessage и CreateChat.
-- Запрос 8b: INSERT ... ON CONFLICT (scope, key) DO NOTHING для дедупликации повторов.
-- body_hash нужен, чтобы отличить "повтор с тем же телом" (успех) от
-- "повтор с другим телом" (ALREADY_EXISTS, ошибка без повтора).
CREATE TABLE idempotency_keys (
    scope        TEXT NOT NULL,          -- 'send_message', 'create_chat'
    key          UUID NOT NULL,          -- client_msg_id или x-idempotency-key
    body_hash    TEXT NOT NULL,          -- SHA-256 канонизированного тела запроса
    result_id    UUID NOT NULL,          -- message_id или chat_id
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);
-- TTL: строки старше 7 суток удаляются фоновым job (вне схемы C4),
-- так как за это время клиентские ретраи уже неактуальны.

-- Список запросов, выполняемых сервисами через эту БД:
--
--   Message Service (связи 8a, 8b):
--     SELECT 1 FROM chat_members WHERE chat_id = $1 AND user_id = $2;
--     INSERT INTO idempotency_keys (scope, key, body_hash, result_id)
--         VALUES ('send_message', $1, $2, $3)
--         ON CONFLICT (scope, key) DO NOTHING
--         RETURNING result_id;
--     SELECT result_id, body_hash FROM idempotency_keys WHERE scope = 'send_message' AND key = $1;
--
--   Chat Service (связь 26a, 26b):
--     INSERT INTO chats (chat_id, type, title) VALUES ($1, $2, $3);
--     INSERT INTO chat_members (chat_id, user_id, role) VALUES ($1, $2, $3), ...;
--     INSERT INTO idempotency_keys (scope, key, body_hash, result_id)
--         VALUES ('create_chat', $1, $2, $3)
--         ON CONFLICT (scope, key) DO NOTHING
--         RETURNING result_id;
--     SELECT result_id, body_hash FROM idempotency_keys WHERE scope = 'create_chat' AND key = $1;
--     SELECT user_id FROM chat_members WHERE chat_id = $1; -- 26b: для GetChatMembers при промахе кэша
