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
