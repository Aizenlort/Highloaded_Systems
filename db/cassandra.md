# Cassandra: хранение сообщений

**СУБД:** Apache Cassandra 5.x, RF=3, consistency level LOCAL_QUORUM для записи и чтения.
**Сервисы:** Message Service (связь 9), History Service (связь 12), Moderation Service (связи 22a, 22b).
**Ключевое пространство:** `messenger`.

ScyllaDB рассматривалась как альтернатива (drop-in замена с тем же CQL и драйверами),
но для текущего этапа выбрана Cassandra: зрелость, документация и размер сообщества
перевешивают выигрыш ScyllaDB в p99 latency. Совместимость протоколов оставляет
путь для миграции без изменения прикладного кода.

## Модель данных

```cql
CREATE KEYSPACE IF NOT EXISTS messenger
    WITH replication = {
        'class': 'NetworkTopologyStrategy',
        'dc1': 3
    };

-- Основная таблица сообщений (партиционирование по чату)
CREATE TABLE IF NOT EXISTS messenger.messages (
    chat_id          uuid,
    server_ts        timestamp,
    message_id       uuid,
    sender_id        uuid,
    text             text,
    chat_type        text,       -- 'personal' | 'group'
    client_msg_id    uuid,
    deleted          boolean,
    PRIMARY KEY ((chat_id), server_ts, message_id)
) WITH CLUSTERING ORDER BY (server_ts DESC, message_id ASC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'}
  AND default_time_to_live = 0;

-- Lookup-таблица для модерации (поиск по message_id без знания chat_id)
CREATE TABLE IF NOT EXISTS messenger.messages_by_id (
    message_id  uuid PRIMARY KEY,
    chat_id     uuid,
    server_ts   timestamp
);
```

## Запросы сервисов

### Message Service (связь 9) - запись сообщения

```cql
-- Запись в основную таблицу
INSERT INTO messenger.messages
    (chat_id, server_ts, message_id, sender_id, text, chat_type, client_msg_id, deleted)
VALUES (?, ?, ?, ?, ?, ?, ?, false);

-- Запись в lookup-таблицу (для последующего поиска модератором)
INSERT INTO messenger.messages_by_id
    (message_id, chat_id, server_ts)
VALUES (?, ?, ?);
```

Идемпотентность: INSERT в Cassandra - upsert по primary key. Повтор с теми же значениями не создаёт новую строку. Дедупликация по `client_msg_id` обеспечивается на уровне Message Service через `idempotency_keys` в PostgreSQL (связь 8b).

### History Service (связь 12) - чтение страницы истории

```cql
SELECT message_id, sender_id, text, server_ts, deleted
FROM messenger.messages
WHERE chat_id = ?
  AND server_ts < ?
ORDER BY server_ts DESC
LIMIT 50;
```
При первой странице (`before_ts` пустой) условие `server_ts < ?` заменяется на `server_ts <= toTimestamp(now())`.

### Moderation Service (связи 22a, 22b) - поиск и удаление по message_id

```cql
-- 22a: Поиск chat_id и server_ts по message_id (через lookup-таблицу)
SELECT chat_id, server_ts FROM messenger.messages_by_id WHERE message_id = ?;

-- 22b: Пометить сообщение удаленным
UPDATE messenger.messages
SET deleted = true
WHERE chat_id = ? AND server_ts = ? AND message_id = ?;
```

Оба запроса идемпотентны: 22a - чистое чтение, 22b - запись конечного состояния.
