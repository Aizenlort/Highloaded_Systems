# ДЗ#2. Контейнерная схема, контракты и расчёт нагрузки

## 1. Изменения относительно ДЗ#1 и допущения к расчётам

Документ продолжает проект мессенджера из ДЗ#1. В рамках ДЗ#2 внесены следующие уточнения и изменения:

1. **Расчёт нагрузки добавлен в `docs/1-requirements.md` (раздел 8):** фиксирует 1 млн DAU, коэффициент пика 5x, средние размеры сообщений и долю попаданий в кэш (80%).
2. **Семантика статуса "Доставлено" уточнена в `docs/1-requirements.md` (раздел 8.1):** это серверный ACK, а не подтверждение устройства получателя. Это позволяет уложить главный сценарий S1 в целевой p99 < 300 мс.
3. **Добавлены контейнеры:** Delivery Worker (для асинхронного fan-out) и Notification Service (для отправки push). Выделены в отдельные сервисы из-за разных профилей нагрузки и причин масштабирования.
4. **Технологический стек:** выбран Apache Cassandra (вместо ScyllaDB) для хранения сообщений. Обоснование: зрелость, размер сообщества и достаточная производительность. Совместимость по CQL оставляет путь для миграции без переписывания кода.
5. **Схема C4 и связи:** в процессе трассировки выявлены и добавлены недостающие связи (24, 25, 26), которые не были очевидны на этапе пре-дизайна.

## 2. Схема C4 уровня 2 (Container)

Сплошная линия - синхронный вызов, результата которого ожидает вызывающая сторона. Пунктирная линия - асинхронное взаимодействие через Kafka (вне пути ответа пользователю). Число у линии - номер связи. Точки измерения метрик M1-M8 отмечены в квадратных скобках в подписях контейнеров и расшифрованы в таблице 2.1.

```mermaid
flowchart TB
    subgraph clients["Clients"]
        Client["Client App<br/>(Mobile / Web)"]
    end

    subgraph entry["Entry Point"]
        GW["API / WebSocket Gateway [M1]<br/>Envoy/Istio + Go WS handler<br/><i>Точка входа, маршрутизация, JWT</i>"]
    end

    subgraph services["Services"]
        MS["Message Service [M2]<br/>(Go)<br/><i>Сохранение и выдача сообщений</i>"]
        CS["Chat Service [M2]<br/>(Go)<br/><i>Управление чатами и участниками</i>"]
        HS["History Service [M2]<br/>(Go)<br/><i>Чтение истории переписки</i>"]
        PS["Presence Service [M2]<br/>(Go)<br/><i>Учет статусов онлайн/печатает</i>"]
        DW["Delivery Worker [M2]<br/>(Go)<br/><i>Fan-out и маршрутизация online/offline</i>"]
        NS["Notification Service [M2]<br/>(Go)<br/><i>Отправка Push через APNs/FCM</i>"]
        MOD["Moderation Service [M2]<br/>(Go)<br/><i>Поиск и удаление сообщений</i>"]
    end

    subgraph storage["Storage"]
        PG[("PostgreSQL [M4]<br/><i>Чаты, участники, идемпотентность</i>")]
        CASS[("Cassandra [M5]<br/><i>История сообщений</i>")]
        REDIS[("Redis [M6]<br/><i>Presence, кэш, дедупликация</i>")]
    end

    subgraph queue["Queue"]
        KAFKA[["Kafka [M3]<br/><i>Асинхронные события</i>"]]
    end

    subgraph external["External"]
        OIDC["OIDC Provider [M7]<br/><i>Внешний провайдер идентификации (JWT)</i>"]
        PUSH["Push Provider [M8]<br/>(APNs / FCM)<br/><i>Внешняя доставка push</i>"]
    end

    Client -->|1| GW
    GW -->|2| OIDC
    GW -->|3| MS
    GW -->|4| HS
    GW -->|5| PS
    GW -->|6| CS
    GW -->|7| MOD
    MS -->|8| PG
    MS -->|9| CASS
    MS -.->|10| KAFKA
    HS -->|11| REDIS
    HS -->|12| CASS
    PS -->|13| REDIS
    PS -.->|14| KAFKA
    KAFKA -.->|15| DW
    DW -->|16| CS
    DW -->|17| GW
    DW -.->|18| KAFKA
    KAFKA -.->|19| NS
    KAFKA -.->|20| GW
    NS -->|21| PUSH
    MOD -->|22| CASS
    MOD -.->|23| KAFKA
    DW -->|24a| REDIS
    DW -->|24b| REDIS
    MOD -->|25| REDIS
    CS -->|26| PG
    NS -->|27| REDIS

    classDef entryPoint fill:#d1ecf1,stroke:#0c5460
    classDef service fill:#e2e3e5,stroke:#383d41
    classDef storage fill:#d4edda,stroke:#155724
    classDef queue fill:#f8d7da,stroke:#721c24
    classDef external fill:#fff3cd,stroke:#856404

    class GW entryPoint
    class MS,CS,HS,PS,DW,NS,MOD service
    class PG,CASS,REDIS storage
    class KAFKA queue
    class OIDC,PUSH external
```

### 2.1. Расшифровка точек измерения метрик

| Обозначение | Где измеряется | Что покрывает | Источник |
| :--- | :--- | :--- | :--- |
| M1 | Gateway | Входящий RPS, коды ответов, WS-соединения, задержка на входе | Прокси (Envoy) + приложение |
| M2 | Каждый сервис (MS, CS, HS, PS, DW, NS, MOD) | gRPC-запросы, ошибки, latency, бизнес-счётчики | Приложение (Prometheus-эндпоинт) |
| M3 | Kafka | Consumer lag, размер топиков, ошибки брокера | Экспортер (Kafka Exporter) |
| M4 | PostgreSQL | QPS, latency запросов, размер таблиц | Экспортер (postgres_exporter) |
| M5 | Cassandra | QPS, p99 latency, размеры таблиц, compaction | Экспортер (cassandra_exporter) |
| M6 | Redis | QPS, hit/miss ratio, память, latency | Экспортер (redis_exporter) |
| M7 | OIDC Provider | Успех/неуспех проверки JWT, latency JWKS | Приложение + API провайдера |
| M8 | Push Provider | Успех/ошибка отправки, latency, квоты | Приложение + API провайдера |

### 2.2. Список контейнеров и связей

| # | Откуда -> Куда | Протокол | Тип | Назначение | Сценарии |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | Client -> GW | HTTPS / WSS | sync | Точка входа | S1-S5 |
| 2 | GW -> OIDC | HTTPS | sync | Проверка JWT (JWKS кэшируется) | S1-S5 |
| 3 | GW -> MS | gRPC | sync | SendMessage, DeliveryReceipt | S1, S4 |
| 4 | GW -> HS | gRPC | sync | GetHistory | S2 |
| 5 | GW -> PS | gRPC | sync | Heartbeat, TypingIndicator | S3 |
| 6 | GW -> CS | gRPC | sync | Управление чатами, GetChatMembers | подготовительный, S4 |
| 7 | GW -> MOD | gRPC | sync | DeleteMessage | S5 |
| 8 | MS -> PG | SQL | sync | Проверка членства (и типа чата), идемпотентность | S1, S4 |
| 9 | MS -> CASS | CQL | sync | Запись сообщения | S1, S4 |
| 10 | MS -> Kafka | producer | async | MessageCreated, MessageDelivered | S1, S4 |
| 11 | HS -> REDIS | RESP | sync | Чтение и запись кэша истории | S2 |
| 12 | HS -> CASS | CQL | sync | Чтение сообщений при miss | S2 |
| 13 | PS -> REDIS | RESP | sync | SETEX presence | S3 |
| 14 | PS -> Kafka | producer | async | PresenceUpdated | S3 |
| 15 | Kafka -> DW | consumer | async | MessageCreated, MessageDeleted | S1, S4, S5 |
| 16 | DW -> CS | gRPC | sync | GetChatMembers для fan-out | S4 |
| 17 | DW -> GW | gRPC | sync | DeliverMessage онлайн-получателям | S1, S4 |
| 18 | DW -> Kafka | producer | async | PushRequested | S1, S4 |
| 19 | Kafka -> NS | consumer | async | PushRequested | S1, S4 |
| 20 | Kafka -> GW | consumer | async | PresenceUpdated, MessageDeleted, MessageDelivered | S3, S5, S1 |
| 21 | NS -> PUSH | HTTPS | sync | Отправка push | S1, S4 |
| 22 | MOD -> CASS | CQL | sync | SELECT message + UPDATE deleted | S5 |
| 23 | MOD -> Kafka | producer | async | MessageDeleted | S5 |
| 24a | DW -> REDIS | RESP | sync | GET presence (чтение) | S1, S4 |
| 24b | DW -> REDIS | RESP | sync | SET NX processed:msg (запись) | S1, S4 |
| 25 | MOD -> REDIS | RESP | sync | UNLINK history:{chat_id}:* - инвалидация кэша | S5 |
| 26 | CS -> PG | SQL | sync | Создание чата, чтение участников | подготовительный, S4 |
| 27 | NS -> REDIS | RESP | sync | SET NX processed:push (запись) | S1, S4 |

## 3. Трассировка сценариев (TRACE)

### Общие допущения для трассировок
- Валидация JWT на шлюзе выполняется по кэшированным публичным ключам OIDC (JWKS, TTL 1 час). Обращение к OIDC по связи 2 происходит только при промахе кэша ключей.
- Связь 1 (Client -> Gateway) присутствует в каждом сценарии как точка входа.
- Шаги с пометкой "после ответа" выполняются асинхронно и не входят в бюджет p99 сценария на стороне отправителя.
- Номера связей соответствуют C4-схеме (раздел 2). Новые связи, обнаруженные при трассировке (24, 25, 26), добавлены в схему.

### S0. Создание чата (подготовительный)

| Шаг | Связь | Операция | Данные |
| :--- | :--- | :--- | :--- |
| 1 | 1 | CreateChat (HTTPS) | type, member_ids, idempotency_key |
| 2 | 6a | ChatService.CreateChat (gRPC) | |
| 3 | 26a | INSERT chats, chat_members, idempotency_keys (PG) | |
| 4 | - | Ответ клиенту (201 Created) | chat_id |

### S1. Отправка и доставка личного сообщения (главный сценарий)

Целевой p99 < 300 мс на участке до серверного ACK (семантика "Доставлено", см. `../docs/1-requirements.md`, раздел 8.1). Асинхронная доставка до устройства получателя и получение DeliveryReceipt - отдельный freshness-SLO.

| Шаг | Связь | Операция | Данные |
| :--- | :--- | :--- | :--- |
| 1 | 1 | SendMessage (WSS/HTTP) | client_msg_id, chat_id, text |
| 2 | 3 | MessageService.SendMessage (gRPC) | |
| 3 | 8a | SELECT chat_member, chat_type (PG) | Проверка членства и типа чата |
| 4 | 8b | INSERT idempotency_key (PG, ON CONFLICT) | Ключ идемпотентности |
| 5 | 9 | INSERT message (Cassandra, CL=LOCAL_QUORUM) | Запись с RF=3 |
| 6 | 10 | publish MessageCreated | key=chat_id |
| 7 | - | Ответ ACK отправителю A (Sent) | message_id, timestamp |
| 8, после ответа | 15 | MessageCreated -> Delivery Worker | |
| 9, после ответа | 24b | SET NX processed:msg:{message_id} (Redis) | Проверка на дубль |
| 10, после ответа | 24a | GET presence:{user_id_B} (Redis) | Онлайн / офлайн |
| 11а, после ответа (онлайн) | 17 | DeliverMessage по WebSocket | |
| 11б, после ответа (офлайн) | 18 | publish PushRequested | |
| 12б, после ответа | 19 | PushRequested -> Notification Service | |
| 13б, после ответа | 27 | SET NX processed:push:{message_id}:{recipient_id} (Redis) | Проверка на дубль push |
| 14б, после ответа | 21 | HTTPS APNs/FCM send | |
| 15, после ответа | 1 | DeliveryReceipt от клиента B | message_id, state=Delivered |
| 16, после ответа | 3 | MessageService.DeliveryReceipt (gRPC) | |
| 17, после ответа | 10 | publish MessageDelivered | |
| 18, после ответа | 20 | MessageDelivered -> Gateway | |
| 19, после ответа | 1 | Push MessageDelivered по WS клиенту A | Статус "Delivered" у A |

Допущение: состояние Delivered не персистится (эфемерно, транслируется через WS). Если A офлайн в момент получения receipt - статус ему не доставляется; допустимо для MVP.

### S2. Загрузка истории переписки (50 сообщений)

Целевой p99 < 800 мс. Cache hit доля h=80%.

| Шаг | Связь | Операция | Данные |
| :--- | :--- | :--- | :--- |
| 1 | 1 | GetHistory (HTTPS) | chat_id, cursor, limit=50 |
| 2 | 4 | HistoryService.GetHistory (gRPC) | |
| 3 | 11 | GET history:{chat_id}:{cursor} | |
| 4а, при hit | - | Ответ клиенту из кэша | 50 сообщений |
| 4б, при miss | 12 | SELECT messages WHERE chat_id, ts < cursor LIMIT 50 (Cassandra) | |
| 5б, при miss | 11 | SETEX history:{chat_id}:{cursor} TTL=300 | Кэш заполнен |
| 6б, при miss | - | Ответ клиенту | |

### S3. Обновление статуса "онлайн" / "печатает..."

Целевой p99 < 500 мс.

| Шаг | Связь | Операция | Данные |
| :--- | :--- | :--- | :--- |
| 1 | 1 | Heartbeat / TypingIndicator (WSS) | user_id, state |
| 2 | 5 | PresenceService.Heartbeat (gRPC) | |
| 3 | 13 | SETEX presence:{user_id} TTL=15 | state=online / typing |
| 4 | 14 | publish PresenceUpdated | key=user_id |
| 5 | - | Ответ ACK клиенту | |
| 6, после ответа | 20 | PresenceUpdated -> Gateway | |
| 7, после ответа | 1 | Push по WS подписчикам (контактам) | Получатели видят новый статус |

### S4. Отправка сообщения в групповой чат (fan-out на 100 человек)

Целевой p99 < 1200 мс на участке до серверного ACK. Fan-out асинхронный, не входит в бюджет отправителя.

| Шаг | Связь | Операция | Данные |
| :--- | :--- | :--- | :--- |
| 1 | 1 | SendMessage (group) | chat_id, text |
| 2 | 3 | MessageService.SendMessage (gRPC) | |
| 3 | 8a | SELECT chat_member, chat_type (PG) | Проверка членства и типа чата |
| 4 | 8b | INSERT idempotency_key (PG) | |
| 5 | 9 | INSERT message (Cassandra) | |
| 6 | 10 | publish MessageCreated | key=chat_id |
| 7 | - | Ответ ACK отправителю (Sent) | |
| 8, после ответа | 15 | MessageCreated -> Delivery Worker | |
| 9, после ответа | 24b | SET NX processed:msg:{message_id} (Redis) | Проверка на дубль |
| 10, после ответа | 16 | ChatService.GetChatMembers (gRPC) | 100 members (из кэша или PG) |
| 11, после ответа | 26b | SELECT chat_members (PG, при промахе кэша CS) | Список участников |
| 12, после ответа | 24a | MGET presence:{user_id} x100 (pipeline) | online / offline |
| 13, после ответа | 17 (x N онлайн) | DeliverMessage по WebSocket | N ~ 30 (30% активных) |
| 14, после ответа | 18 (x M офлайн) | publish PushRequested | M ~ 70 |
| 15, после ответа | 19 | PushRequested -> Notification Service | |
| 16, после ответа | 27 | SET NX processed:push (Redis) | Проверка на дубль push |
| 17, после ответа | 21 | HTTPS APNs/FCM (rate-limited) | |

Допущение: 30% участников активны в пике (обосновано в `../docs/1-requirements.md`, раздел 8). Шаги 11 и 12 - параллельные вызовы по одной связи.

### S5. Модерация: поиск и удаление сообщения по ID

Целевой p99 в ДЗ1 не задан. Принимаем допущение p99 < 1500 мс как для административной операции. Обоснование: не критична для UX, но требует полной инвалидации кэша и рассылки.

| Шаг | Связь | Операция | Данные |
| :--- | :--- | :--- | :--- |
| 1 | 1 | DeleteMessage (HTTPS) | message_id, reason, moderator_id |
| 2 | 7 | ModerationService.DeleteMessage (gRPC) | |
| 3 | 22a | SELECT message WHERE message_id (Cassandra) | Получение chat_id |
| 4 | 22b | UPDATE messages SET deleted=true (Cassandra) | Флаг удаления |
| 5 | 25 | UNLINK history:{chat_id}:* (Redis) | Асинхронная инвалидация кэша |
| 6 | 23 | publish MessageDeleted | key=chat_id |
| 7 | - | Ответ модератору | |
| 8, после ответа | 20 | MessageDeleted -> Gateway | |
| 9, после ответа | 1 | Push MessageDeletedWs по WS подписчикам чата | Клиенты убирают сообщение из UI |

Допущение: удаление транслируется через broadcast в Gateway. Команда `UNLINK` (связь 25) выполняется неблокирующим образом и не задерживает ответ модератору.

## 4. Контракты (CONTRACTS)

Спецификации лежат в репозитории отдельными файлами: `../api/*.openapi.yaml`, `../api/*.proto`, `../api/*.asyncapi.yaml`, `../db/*.sql`, `../db/*.md`. В таблице указаны имена операций и событий, которые совпадают с именами в спецификациях.

Подномера (1a, 1b, ...) введены там, где по одной связи идут операции с разной идемпотентностью или разными правилами повтора.

| Связь | Откуда и куда | Протокол и тип | Операция | Идемпотентность и чем обеспечена | Ошибки для повтора | Ошибки без повтора |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1a | Client -> GW | WSS, sync | SendMessage | Да, ключ идемпотентности: client_msg_id; GW передаёт его в MS. | 502, 503, 504, обрыв | 400, 401, 403, 404, 409, 422 |
| 1b | Client -> GW | HTTPS, sync | GetHistory | Да, естественная (чтение). | 502, 503, 504, обрыв | 400, 401, 403, 404 |
| 1c | Client -> GW | WSS, sync | Heartbeat | Да, естественная (SETEX). | 502, 503, 504, обрыв | 400, 401, 403 |
| 1d | Client -> GW | WSS, sync | TypingIndicator | Да, естественная (SETEX). | 502, 503, 504, обрыв | 400, 401, 403 |
| 1e | Client -> GW | HTTPS, sync | DeleteMessage | Да, естественная (UPDATE). | 502, 503, 504, обрыв | 400, 401, 403, 404 |
| 1f | Client -> GW | HTTPS, sync | DeliveryReceipt | Да, естественная по (message_id, state). | 502, 503, 504, обрыв | 400, 401, 404 |
| 1g | Client -> GW | HTTPS, sync | CreateChat | Да, ключ идемпотентности (x-idempotency-key). | 502, 503, 504, обрыв | 400, 401, 403, 409 |
| 1h | GW -> Client | WSS, async (server push) | MessageDeletedWs | Да, естественная: broadcast deleted=true; дубль не меняет UI. | Не применимо (серверный push; при обрыве клиент переподключается) | Не применимо |
| 2 | GW -> OIDC | HTTPS, sync | GetJwks | Да, естественная (чтение). | 503, 504, таймаут | 401, 403, 404 |
| 3a | GW -> MS | gRPC, sync | MessageService.SendMessage | Да, ключ идемпотентности (client_msg_id). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, NOT_FOUND, PERMISSION_DENIED, ALREADY_EXISTS (как успех) |
| 3b | GW -> MS | gRPC, sync | MessageService.DeliveryReceipt | Да, естественная по (message_id, state); дубль события в Kafka дедуплицируется. | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, NOT_FOUND |
| 4 | GW -> HS | gRPC, sync | HistoryService.GetHistory | Да, естественная (чтение). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, NOT_FOUND, PERMISSION_DENIED |
| 5a | GW -> PS | gRPC, sync | PresenceService.Heartbeat | Да, естественная (SETEX). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, PERMISSION_DENIED |
| 5b | GW -> PS | gRPC, sync | PresenceService.TypingIndicator | Да, естественная (SETEX). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, PERMISSION_DENIED |
| 6a | GW -> CS | gRPC, sync | ChatService.CreateChat | Да, ключ идемпотентности (x-idempotency-key). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, PERMISSION_DENIED, ALREADY_EXISTS (как успех) |
| 6b | GW -> CS | gRPC, sync | ChatService.GetChatMembers | Да, естественная (чтение). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, NOT_FOUND, PERMISSION_DENIED |
| 7 | GW -> MOD | gRPC, sync | ModerationService.DeleteMessage | Да, естественная (UPDATE); дубль события дедуплицируется. | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, NOT_FOUND, PERMISSION_DENIED |
| 8a | MS -> PG | SQL, sync | SELECT chat_member, chat_type | Да, естественная (чтение). | connection error, 40001, 40P01 | 08xxx, 42xxx |
| 8b | MS -> PG | SQL, sync | INSERT idempotency_key | Да, естественная (ON CONFLICT). | connection error, 40001, 40P01 | 08xxx, 42xxx |
| 9 | MS -> CASS | CQL, sync | INSERT INTO messages | Да, естественная (upsert по PK). | Unavailable, Timeout, WriteTimeout | InvalidQuery, Unauthorized |
| 10a | MS -> Kafka | producer, async | MessageCreated | Да (enable.idempotence=true). | RetriableException | RecordTooLargeException, AuthorizationException |
| 10b | MS -> Kafka | producer, async | MessageDelivered | Да (enable.idempotence=true). | RetriableException | RecordTooLargeException, AuthorizationException |
| 11a | HS -> REDIS | RESP, sync | GET history:{chat_id}:{cursor} | Да, естественная (чтение). | connection error, timeout | WRONGTYPE, NOAUTH |
| 11b | HS -> REDIS | RESP, sync | SETEX history:{chat_id}:{cursor} | Да, естественная (SETEX). | connection error, timeout | WRONGTYPE, NOAUTH |
| 12 | HS -> CASS | CQL, sync | SELECT messages WHERE chat_id... | Да, естественная (чтение). | Unavailable, Timeout | InvalidQuery, Unauthorized |
| 13 | PS -> REDIS | RESP, sync | SETEX presence:{user_id} | Да, естественная (SETEX). | connection error, timeout | WRONGTYPE, NOAUTH |
| 14 | PS -> Kafka | producer, async | PresenceUpdated | Да (enable.idempotence=true). | RetriableException | RecordTooLargeException, AuthorizationException |
| 15 | Kafka -> DW | consumer, async | MessageCreated, MessageDeleted | Да, консьюмер дедуплицирует через SET NX processed:msg | RetriableException (retry+DLQ) | Невалидное сообщение (DLQ) |
| 16 | DW -> CS | gRPC, sync | ChatService.GetChatMembers | Да, естественная (чтение). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, NOT_FOUND |
| 17 | DW -> GW | gRPC, sync | Gateway.DeliverMessage | Да, естественная по (message_id, recipient_id). | UNAVAILABLE, DEADLINE_EXCEEDED | INVALID_ARGUMENT, PERMISSION_DENIED (NOT_FOUND=офлайн) |
| 18 | DW -> Kafka | producer, async | PushRequested | Да (enable.idempotence=true). | RetriableException | RecordTooLargeException, AuthorizationException |
| 19 | Kafka -> NS | consumer, async | PushRequested | Да, консьюмер дедуплицирует через SET NX processed:push | RetriableException (retry+DLQ) | Невалидное сообщение (DLQ) |
| 20a | Kafka -> GW | consumer, async | PresenceUpdated | Да, естественная (broadcast). | RetriableException (retry+DLQ) | Невалидное сообщение (DLQ) |
| 20b | Kafka -> GW | consumer, async | MessageDeleted | Да, естественная (broadcast). | RetriableException (retry+DLQ) | Невалидное сообщение (DLQ) |
| 20c | Kafka -> GW | consumer, async | MessageDelivered | Да, естественная (broadcast). | RetriableException (retry+DLQ) | Невалидное сообщение (DLQ) |
| 21 | NS -> PUSH | HTTPS, sync | SendPush | Нет (не идемпотентна). | 500, 503, 429, таймаут | 400 (BadToken), 410 (Unregistered), 403 |
| 22a | MOD -> CASS | CQL, sync | SELECT message WHERE message_id | Да, естественная (чтение). | Unavailable, Timeout | InvalidQuery, Unauthorized |
| 22b | MOD -> CASS | CQL, sync | UPDATE messages SET deleted=true | Да, естественная (UPDATE). | Unavailable, Timeout | InvalidQuery, Unauthorized |
| 23 | MOD -> Kafka | producer, async | MessageDeleted | Да (enable.idempotence=true). | RetriableException | RecordTooLargeException, AuthorizationException |
| 24a | DW -> REDIS | RESP, sync | GET presence:{user_id} | Да, естественная (чтение). | connection error, timeout | WRONGTYPE, NOAUTH |
| 24b | DW -> REDIS | RESP, sync | SET NX processed:msg:{message_id} | Да, естественная (NX). | connection error, timeout | WRONGTYPE, NOAUTH |
| 25 | MOD -> REDIS | RESP, sync | UNLINK history:{chat_id}:* | Да, естественная (UNLINK). | connection error, timeout | WRONGTYPE, NOAUTH |
| 26a | CS -> PG | SQL, sync | INSERT chats, chat_members... | Да, ключ идемпотентности (x-idempotency-key). | connection error, 40001, 40P01 | 08xxx, 42xxx |
| 26b | CS -> PG | SQL, sync | SELECT chat_members | Да, естественная (чтение). | connection error, 40001, 40P01 | 08xxx, 42xxx |
| 27 | NS -> REDIS | RESP, sync | SET NX processed:push:{msg}:{rcpt} | Да, естественная (NX). | connection error, timeout | WRONGTYPE, NOAUTH |

### 4.1. Примечания к таблице

1. **Подномера 1a-1e** введены, потому что по связи 1 идут операции с разной идемпотентностью и разными кодами ошибок.
2. **Связь 15 (Kafka -> DW)** - консьюмер читает сам, поэтому "ошибки для повтора" относятся к обработке сообщения внутри консьюмера. Повтор обеспечивается retry-политикой консьюмера с backoff и DLQ.
3. **Связь 17 (DW -> GW)**: NOT_FOUND означает, что клиент отключился. Это не ошибка для повтора - DW переводит получателя в офлайн-ветку (связь 18).
4. **Связь 21 (NS -> PUSH)**: единственная неидемпотентная операция в таблице. Дубли схлопываются на стороне провайдера через collapse-id, но это не идемпотентность на нашей стороне.
5. **Связи 10a/10b, 14, 18, 23** идемпотентны за счёт `enable.idempotence=true` у Kafka-продюсера. Это гарантирует отсутствие дублей при retry внутри продюсера, но не защищает от дублей при повторной публикации на уровне приложения - для этого используется ключ сообщения (message_id или user_id).
6. Серверные события по WebSocket (связь 1, направление GW -> Client) описаны в `api/websocket.asyncapi.yaml`: `NewMessageWs` (S1, S4), `DeliveryReceiptWs` (S1), `PresenceUpdatedWs` (S3), `MessageDeletedWs` (S5). Они идемпотентны по идентификатору/конечному состоянию; повторная доставка не меняет UI. Сервер не повторяет push по WS; при обрыве клиент переподключается и получает актуальное состояние из истории/повторного запроса.

### 5. Нагрузка между контейнерами (LOAD и TRAFFIC)

Базовые показатели сценариев (из `../docs/1-requirements.md`, раздел 8):
- **S1 (Личное сообщение):** 463 ср. / 2315 пик. RPS. (Отправка сообщений).
- **S1-R (Квитанция):** 463 ср. / 2315 пик. RPS. (Каждый доставленный получает квитанцию, 1:1 для личек).
- **S2 (История):** 116 ср. / 580 пик. RPS. Кэш hit = 0.8.
- **S3 (Presence):** 2000 ср. / 10000 пик. RPS.
- **S4 (Групповое):** 58 ср. / 290 пик. RPS. Онлайн 30%, офлайн 70%.
- **S5 (Модерация):** 10 ср. / 50 пик. RPS. *Допущение: 1% от DAU (10 000 чел.) в сутки совершают действие модерации (10 000 / 86400 = 0.11 RPS). Округляем до 10 RPS для запаса на пики.*
- **S0 (Создание чата):** 5 ср. / 25 пик. RPS. (Оценка: 1 новый чат на 100 пользователей в сутки).

### 5.1. Таблица LOAD

| Связь | Средний RPS: расчёт | Пиковый RPS: расчёт | Что учтено |
| :--- | :--- | :--- | :--- |
| **1** | S1 + S1-R + S2 + S3 + S4 + S5 + S0 = 463+463+116+2000+58+10+5 = **3115** | 2315+2315+580+10000+290+50+25 = **15575** | Все входящие запросы (Send, Receipt, History, Heartbeat, Delete, Create) |
| **2** | 3115 * 0.01 = **31.15** | 15575 * 0.01 = **155.75** | 1% промахов кэша JWKS на шлюзе |
| **3** | S1 + S4 (Send) + S1-R (Receipt) = 463+58+463 = **984** | 2315+290+2315 = **4920** | Вызовы Message Service (SendMessage + DeliveryReceipt) |
| **4** | S2 = **116** | S2 = **580** | Запросы истории |
| **5** | S3 = **2000** | S3 = **10000** | Heartbeat / Typing |
| **6** | S0 (CreateChat) = **5** | S0 = **25** | Создание чатов |
| **7** | S5 = **10** | S5 = **50** | Модерация (DeleteMessage) |
| **8** | (S1 + S4) * 2 = 521 * 2 = **1042** | 2605 * 2 = **5210** | 2 запроса от MS: SELECT участника + INSERT идемпотентности |
| **9** | S1 + S4 = 463 + 58 = **521** | 2315 + 290 = **2605** | Запись сообщения в Cassandra |
| **10** | S1+S4 (Created) + S1-R (Delivered) = 521 + 463 = **984** | 2605 + 2315 = **4920** | Публикация событий MessageCreated и MessageDelivered |
| **11** | S2 * (1 + 0.2) = 116 * 1.2 = **139.2** | 580 * 1.2 = **696** | 1 GET (11a) + 0.2 SETEX при промахе (11b) |
| **12** | S2 * 0.2 = 116 * 0.2 = **23.2** | 580 * 0.2 = **116** | Чтение из Cassandra при промахе кэша |
| **13** | S3 = **2000** | S3 = **10000** | SETEX presence |
| **14** | S3 = **2000** | S3 = **10000** | Публикация PresenceUpdated |
| **15** | S1 + S4 = 463 + 58 = **521** | 2315 + 290 = **2605** | Чтение MessageCreated консьюмером DW |
| **16** | S4 = **58** | S4 = **290** | Запрос GetChatMembers для fan-out |
| **17** | S1_onl + S4_onl = (463*0.5) + (58*30) = **1971.5** | (2315*0.5) + (290*30) = **9857.5** | Доставка онлайн: 50% для S1, 30 чел. для S4 |
| **18** | S1_off + S4_off = (463*0.5) + (58*70) = **4291.5** | (2315*0.5) + (290*70) = **21457.5** | Отправка PushRequested |
| **19** | = Связь 18 = **4291.5** | = Связь 18 = **21457.5** | Чтение PushRequested консьюмером NS |
| **20** | S3 + S1-R + S5 = 2000 + 463 + 10 = **2473** | 10000 + 2315 + 50 = **12365** | Broadcast событий через GW (Presence, Delivered, Deleted) |
| **21** | = Связь 19 = **4291.5** | = Связь 19 = **21457.5** | Отправка HTTP в APNs / FCM |
| **22** | S5 * 2 = 10 * 2 = **20** | 50 * 2 = **100** | 2 запроса модерации: SELECT + UPDATE |
| **23** | S5 = **10** | S5 = **50** | Публикация MessageDeleted |
| **24a** | S1 + S4 = 463 + 58 = **521** | 2315 + 290 = **2605** | Чтение presence (GET/MGET) в DW |
| **24b** | S1 + S4 = 463 + 58 = **521** | 2315 + 290 = **2605** | Запись дедупликации (SET NX) в DW |
| **25** | S5 = **10** | S5 = **50** | Инвалидация кэша истории (UNLINK) |
| **26** | S0 (CreateChat) + S4_miss (GetMembers) = 5 + 5.8 = **10.8** | 25 + 29 = **54** | Запись чатов + чтение участников при 10% промахе кэша CS |
| **27** | S1_off + S4_off = **4291.5** | = Связь 18 = **21457.5** | Запись дедупликации (SET NX) в NS |

### 5.2. Таблица TRAFFIC

Единицы десятичные: 1 МБ = 1000 КБ. При расчёте используются только полезные данные (payload).

| Связь | Размер сообщения (Запрос / Ответ) | Откуда размер | Средний, МБ/с | Пиковый, МБ/с |
| :--- | :--- | :--- | :--- | :--- |
| 1 | Req: 0.4 КБ / Res: 2.3 КБ | Усреднено по всем сценариям | 3115*2.7/1000 = **8.41** | 15575*2.7/1000 = **42.05** |
| 2 | Req: 0.1 КБ / Res: 2 КБ | JWKS | 31.15*2.1/1000 = **0.06** | 155.75*2.1/1000 = **0.32** |
| 3 | Req: 0.7 КБ / Res: 0.2 КБ | proto: SendMessage (1КБ) + Receipt (0.1КБ) | 984*0.9/1000 = **0.88** | 4920*0.9/1000 = **4.42** |
| 4 | Req: 0.1 КБ / Res: 50 КБ | proto: GetHistory | 116*50.1/1000 = **5.81** | 580*50.1/1000 = **29.05** |
| 5 | Req: 0.05 КБ / Res: 0.05 КБ | proto: Heartbeat | 2000*0.1/1000 = **0.20** | 10000*0.1/1000 = **1.00** |
| 6 | Req: 0.5 КБ / Res: 0.1 КБ | proto: CreateChat | 5*0.6/1000 = **0.003** | 25*0.6/1000 = **0.015** |
| 7 | Req: 0.1 КБ / Res: 0.1 КБ | proto: DeleteMessage | 10*0.2/1000 = **0.002** | 50*0.2/1000 = **0.01** |
| 8 | Req: 0.2 КБ / Res: 0.1 КБ | SQL запросы | 1042*0.3/1000 = **0.31** | 5210*0.3/1000 = **1.56** |
| 9 | Req: 1 КБ / Res: 0 КБ | Cassandra INSERT | 521*1/1000 = **0.52** | 2605*1/1000 = **2.60** |
| 10 | Req: 1 КБ / Res: 0 КБ | AsyncAPI: MsgCreated/Delivered | 984*1/1000 = **0.98** | 4920*1/1000 = **4.92** |
| 11 | Req: 0.1 КБ / Res: 50 КБ | Redis (hit/miss) | (139.2*0.1 + 139.2*10)/1000 = **1.40** | (696*0.1 + 696*10)/1000 = **7.02** |
| 12 | Req: 0.1 КБ / Res: 50 КБ | Cassandra SELECT | 23.2*50.1/1000 = **1.16** | 116*50.1/1000 = **5.81** |
| 13 | Req: 0.05 КБ / Res: 0 КБ | Redis SETEX | 2000*0.05/1000 = **0.10** | 10000*0.05/1000 = **0.50** |
| 14 | Req: 0.1 КБ / Res: 0 КБ | AsyncAPI: Presence | 2000*0.1/1000 = **0.20** | 10000*0.1/1000 = **1.00** |
| 15 | Req: 1 КБ / Res: 0 КБ | Kafka MsgCreated | 521*1/1000 = **0.52** | 2605*1/1000 = **2.60** |
| 16 | Req: 0.1 КБ / Res: 2 КБ | 100 UUID | 58*2.1/1000 = **0.12** | 290*2.1/1000 = **0.60** |
| 17 | Req: 1 КБ / Res: 0.1 КБ | proto: DeliverMessage | 1971.5*1.1/1000 = **2.16** | 9857.5*1.1/1000 = **10.84** |
| 18 | Req: 1 КБ / Res: 0 КБ | AsyncAPI: PushRequested | 4291.5*1/1000 = **4.29** | 21457.5*1/1000 = **21.45** |
| 19 | Req: 1 КБ / Res: 0 КБ | Kafka PushRequested | 4291.5*1/1000 = **4.29** | 21457.5*1/1000 = **21.45** |
| 20 | Req: 0.5 КБ / Res: 0 КБ | AsyncAPI: события в GW | 2473*0.5/1000 = **1.23** | 12365*0.5/1000 = **6.18** |
| 21 | Req: 1 КБ / Res: 0.2 КБ | APNs/FCM HTTP | 4291.5*1.2/1000 = **5.14** | 21457.5*1.2/1000 = **25.74** |
| 22 | Req: 0.2 КБ / Res: 0.2 КБ | CQL SELECT/UPDATE | 20*0.4/1000 = **0.008** | 100*0.4/1000 = **0.04** |
| 23 | Req: 0.2 КБ / Res: 0 КБ | AsyncAPI: MsgDeleted | 10*0.2/1000 = **0.002** | 50*0.2/1000 = **0.01** |
| 24a | Req: 0.1 КБ / Res: 0.1 КБ | Redis GET / MGET | 521*0.2/1000 = **0.10** | 2605*0.2/1000 = **0.52** |
| 24b | Req: 0.1 КБ / Res: 0 КБ | Redis SET NX | 521*0.1/1000 = **0.05** | 2605*0.1/1000 = **0.26** |
| 25 | Req: 0.1 КБ / Res: 0 КБ | Redis UNLINK | 10*0.1/1000 = **0.001** | 50*0.1/1000 = **0.005** |
| 26 | Req: 0.5 КБ / Res: 2 КБ | SQL запросы CS | (5*0.5 + 5.8*0.1 + 5*0.1 + 5.8*2)/1000 = **0.015** | (25*0.5 + 29*0.1 + 25*0.1 + 29*2)/1000 = **0.073** |
| 27 | Req: 0.1 КБ / Res: 0 КБ | Redis SET NX | 4291.5*0.1/1000 = **0.43** | 21457.5*0.1/1000 = **2.14** |

**Выводы по нагрузке:**
1. **Самый высокий RPS** теперь приходится на точку входа (связь 1) - 15 575 RPS в пике. Это оправдывает использование мощного шлюза (Envoy/Istio) и балансировщика. На втором месте - фоновые проверки presence (связи 5, 13, 14) с 10 000 RPS.
2. **Самый высокий трафик** также генерирует Gateway (связь 1) - до 42 МБ/с в пике (из-за ответов с историей). За ним следуют fan-out push-уведомления (связи 18, 19, 21) - до 25 МБ/с. Это требует сжатия данных на уровне шлюза.
3. **Чтение истории** (связи 4, 11, 12) создает существенную нагрузку на сеть (до 29 МБ/с), но кэш в Redis снимает 80% этой нагрузки с Cassandra.

## 6. Бюджет задержки (BUDGET)

Правило суммирования: последовательные вызовы складываются, параллельные вызовы берут максимум.
Формула времени с повторами: `n * t + (n - 1) * p`, где `n` - число попыток, `t` - таймаут попытки, `p` - пауза между попытками.
Для каждой попытки родительского вызова `perTryTimeout` должен быть больше суммы вложенных вызовов в одной попытке; общий `timeout` - больше `n * t + (n - 1) * p`.

### 6.1. Сценарий S1 (Личное сообщение). Целевой p99 < 300 мс

| Участок | Тип | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- | :--- |
| Сеть: Client -> GW (связь 1a) | Своя работа | - | 50 |
| GW: обработка и маршрутизация | Своя работа | - | 5 |
| GW -> MS (связь 3a) | Последовательно | 2 попытки x 65 мс, пауза 10 мс (140 мс) | 150 |
| *Внутри MS: валидация и подготовка* | *Своя работа* | *-* | *5* |
| *Внутри MS: PG 8a (SELECT)* | *Последовательно* | *2 попытки x 5 мс, пауза 2 мс (12 мс)* | *12* |
| *Внутри MS: PG 8b (INSERT idempotency)* | *Последовательно* | *2 попытки x 5 мс, пауза 2 мс (12 мс)* | *12* |
| *Внутри MS: Cassandra 9* | *Последовательно* | *2 попытки x 8 мс, пауза 4 мс (20 мс)* | *20* |
| *Внутри MS: Kafka 10a* | *Последовательно* | *2 попытки x 4 мс, пауза 2 мс (10 мс)* | *10* |
| Сеть: GW -> Client (ACK) | Своя работа | - | 50 |
| **Итого** | | **Сумма: 50+5+150+50 = 255 мс** | **< 300 мс** |

*Примечание:* Внутри одной попытки 3a: 5+12+12+20+10 = 59 мс < 65 мс `perTryTimeout`. Общий timeout 3a 150 мс > 2*65+10 = 140 мс. Запас S1 45 мс. Проверка JWT по кэшированным JWKS в типовом пути не выполняется; при промахе JWKS см. 6.7.
*После ответа:* GW -> MS (3b, DeliveryReceipt): 2 попытки x 20 мс, пауза 5 мс (45 мс), бюджет 50 мс; внутри MS: валидация 5 мс + Kafka 10b 2x5+2 = 12 мс, итого 17 мс < 20 мс.

### 6.2. Сценарий S2 (Загрузка истории). Целевой p99 < 800 мс

| Участок | Тип | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- | :--- |
| Сеть: Client -> GW (связь 1b) | Своя работа | - | 50 |
| GW -> HS (связь 4) | Последовательно | 2 попытки x 260 мс, пауза 10 мс (530 мс) | 550 |
| *Внутри HS: Redis 11a* | *Последовательно* | *2 попытки x 5 мс, пауза 2 мс (12 мс)* | *15* |
| *Внутри HS: Cassandra 12 (при miss)* | *Последовательно* | *2 попытки x 100 мс, пауза 20 мс (220 мс)* | *230* |
| *Внутри HS: сериализация JSON* | *Своя работа* | *-* | *10* |
| Сеть: GW -> Client (ответ 50 КБ) | Своя работа | - | 100 |
| **Итого (синхронный путь)** | | **Сумма: 50+550+100 = 700 мс** | **< 800 мс** |

*Примечание:* Внутри одной попытки 4: 12+220+10 = 242 мс < 260 мс `perTryTimeout`. При попадании в кэш вызов 12 пропускается. Общий timeout 4 550 мс > 2*260+10 = 530 мс.
*После ответа:* HS -> Redis (11b, SETEX): 1 попытка x 10 мс, бюджет 15 мс.

### 6.3. Сценарий S3 (Presence / Heartbeat). Целевой p99 < 500 мс

| Участок | Тип | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- | :--- |
| Сеть: Client -> GW (связь 1c) | Своя работа | - | 50 |
| GW -> PS (связь 5a/5b) | Последовательно | 2 попытки x 20 мс, пауза 5 мс (45 мс) | 50 |
| *Внутри PS: Redis 13* | *Последовательно* | *2 попытки x 5 мс, пауза 2 мс (12 мс)* | *15* |
| PS -> Kafka (связь 14) | После ответа | 2 попытки x 5 мс, пауза 2 мс (12 мс) | 15 |
| Сеть: GW -> Client (ACK) | Своя работа | - | 50 |
| **Итого (синхронный путь)** | | **Сумма: 50+50+50 = 150 мс** | **< 500 мс** |

*Примечание:* Внутри одной попытки 5a/5b: 12 мс < 20 мс. Общий timeout 5a/5b 50 мс > 2*20+5 = 45 мс. SLO S3 измеряет ACK отправителю; доставка статуса контактам учитывается SLO Eventual.

### 6.4. Сценарий S4 (Групповое сообщение). Целевой p99 < 1200 мс

**Синхронный путь (до серверного ACK):** идентичен S1. Итого: **255 мс < 1200 мс**.

**Асинхронный путь (fan-out, после ответа отправителю):**

| Участок | Тип | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- | :--- |
| Kafka -> DW (связь 15) | Последовательно | 1 попытка (читает консьюмер) | 50 |
| DW -> Redis (связь 24b, SET NX) | Последовательно | 2 попытки x 5 мс, пауза 2 мс (12 мс) | 15 |
| DW -> CS (связь 16) | Последовательно | 2 попытки x 60 мс, пауза 10 мс (130 мс) | 140 |
| *Внутри CS: PG (связь 26b, при промахе кэша)* | *Последовательно* | *2 попытки x 20 мс, пауза 5 мс (45 мс)* | *50* |
| DW -> Redis (связь 24a, MGET) | Последовательно | 2 попытки x 10 мс, пауза 2 мс (22 мс) | 30 |
| DW -> GW (связь 17, параллельно) | Параллельно | 2 попытки x 80 мс, пауза 20 мс (180 мс) | 200 |
| Сеть: GW -> Client (WS push) | Своя работа | - | 100 |
| **Итого (асинхронный путь)** | | **Сумма: 50+15+140+30+200+100 = 535 мс** | **< 1200 мс** |

*Примечание:* Внутри одной попытки 16: 45 (26b) + 5 (обработка CS) = 50 мс < 60 мс `perTryTimeout`. Общий timeout 16 140 мс > 2*60+10 = 130 мс. Общее время доставки последнему получателю ~255 (ACK) + 535 (fan-out) = 790 мс < 1200 мс.

### 6.5. Сценарий S5 (Модерация). Целевой p99 < 1500 мс (допущение)

| Участок | Тип | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- | :--- |
| Сеть: Client -> GW (связь 1e) | Своя работа | - | 50 |
| GW -> MOD (связь 7) | Последовательно | 2 попытки x 260 мс, пауза 10 мс (530 мс) | 550 |
| *Внутри MOD: Cassandra 22a* | *Последовательно* | *2 попытки x 55 мс, пауза 10 мс (120 мс)* | *125* |
| *Внутри MOD: Cassandra 22b* | *Последовательно* | *2 попытки x 55 мс, пауза 10 мс (120 мс)* | *125* |
| *Внутри MOD: валидация* | *Своя работа* | *-* | *5* |
| Сеть: GW -> Client (ACK) | Своя работа | - | 50 |
| **Итого (синхронный путь)** | | **Сумма: 50+550+50 = 650 мс** | **< 1500 мс** |

*Примечание:* Внутри одной попытки 7: 120+120+5 = 245 мс < 260 мс `perTryTimeout`. Общий timeout 7 550 мс > 2*260+10 = 530 мс.
*После ответа:* MOD -> Redis (25, UNLINK): 1 попытка x 20 мс, бюджет 25 мс. MOD -> Kafka (23): 2 попытки x 10 мс, пауза 5 мс (25 мс), бюджет 30 мс.

### 6.6. Сценарий S0 (Создание чата). Целевой p99 < 500 мс (допущение)

| Участок | Тип | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- | :--- |
| Сеть: Client -> GW (связь 1g) | Своя работа | - | 50 |
| GW -> CS (связь 6a) | Последовательно | 2 попытки x 80 мс, пауза 10 мс (170 мс) | 180 |
| *Внутри CS: PG (связь 26a)* | *Последовательно* | *2 попытки x 30 мс, пауза 5 мс (65 мс)* | *70* |
| *Внутри CS: валидация* | *Своя работа* | *-* | *5* |
| Сеть: GW -> Client (ACK) | Своя работа | - | 50 |
| **Итого** | | **Сумма: 50+180+50 = 280 мс** | **< 500 мс** |

*Примечание:* Внутри одной попытки 6a: 65+5 = 70 мс < 80 мс `perTryTimeout`.

### 6.7. Синхронные связи вне основного пути и при промахе кэша

| Связь и назначение | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- |
| 2: GW -> OIDC `GetJwks` (только при промахе JWKS, ~1% запросов S1) | 2 попытки x 50 мс, пауза 10 мс (110 мс) | 120 |
| 6a: GW -> CS `CreateChat` | 2 попытки x 80 мс, пауза 10 мс (170 мс) | 180 |
| 6b: GW -> CS `GetChatMembers` | 2 попытки x 60 мс, пауза 10 мс (130 мс) | 140 |
| 26a: CS -> PG `CreateChat` (INSERT chats, chat_members, idempotency_keys) | 2 попытки x 30 мс, пауза 5 мс (65 мс) | 70 |
| 26b: CS -> PG `GetChatMembers` (SELECT chat_members) | 2 попытки x 20 мс, пауза 5 мс (45 мс) | 50 |

*Примечание:* Для 2 (OIDC) промах JWKS происходит примерно в 1% запросов; этот случай учитывается в 1% бюджета ошибок S1. Для 6b и 16 внутри одной попытки CS->PG 26b занимает до 45 мс + 5 мс обработки CS = 50 мс < 60 мс `perTryTimeout`.

### 6.8. Вызовы вне пути ответа пользователю

| Связь и назначение | Таймаут и повторы | Бюджет (мс) |
| :--- | :--- | :--- |
| 3b: GW -> MS `DeliveryReceipt` | 2 попытки x 20 мс, пауза 5 мс (45 мс) | 50 |
| 10b: MS -> Kafka `MessageDelivered` | 2 попытки x 10 мс, пауза 5 мс (25 мс) | 30 |
| 11b: HS -> Redis `SETEX` | 1 попытка x 10 мс | 15 |
| 14: PS -> Kafka `PresenceUpdated` | 2 попытки x 5 мс, пауза 2 мс (12 мс) | 15 |
| 18: DW -> Kafka `PushRequested` | 3 попытки x 1000 мс, пауза 500 мс (4000 мс) | 4500 |
| 19: Kafka -> NS `PushRequested` (обработка консьюмером) | 3 попытки x 1000 мс, пауза 500 мс (4000 мс) | 4500 |
| 21: NS -> PUSH `SendPush` (неидемпотентна) | 1 попытка x 1000 мс | 1000 |
| 20: Kafka -> GW broadcast (`PresenceUpdated`, `MessageDeleted`, `MessageDelivered`) | 2 попытки x 50 мс (100 мс) | 200 |
| 23: MOD -> Kafka `MessageDeleted` | 2 попытки x 10 мс, пауза 5 мс (25 мс) | 30 |
| 24a: DW -> Redis `GET/MGET presence` | 2 попытки x 10 мс, пауза 2 мс (22 мс) | 30 |
| 24b: DW -> Redis `SET NX processed:msg` | 2 попытки x 5 мс, пауза 2 мс (12 мс) | 15 |
| 25: MOD -> Redis `UNLINK` | 1 попытка x 20 мс | 25 |
| 27: NS -> Redis `SET NX processed:push` | 2 попытки x 5 мс, пауза 2 мс (12 мс) | 15 |

## 7. SLO и бюджет ошибок

Для каждого НФТ из ДЗ1 задано целевое состояние, окно оценки и бюджет ошибок. Для расчёта абсолютного числа нарушений используется объём трафика из раздела 5.

| НФТ из ДЗ1 | Хорошее событие или состояние | SLO и окно | Бюджет ошибок |
| :--- | :--- | :--- | :--- |
| **Доступность 99.9%** | Запросы к Gateway не завершаются кодами 5xx или сетевым таймаутом. | >= 99.9% успешных запросов за скользящие 30 суток. | 0.1% от объёма запросов. При среднем 3115 RPS: 3115 * 86400 * 30 * 0.001 ~= **8.07 млн ошибок в месяц**. Эквивалент ~43.2 минуты простоя (при равномерном трафике). |
| **Durability 99.999%** | Сообщение, получившее серверный ACK (связь 3a), не потеряно при отказе одного узла или зоны (RPO=0). | 99.999% подтверждённых сообщений сохранены за 30 суток. Строгое RPO=0 для подтверждённых сообщений. | Для зонального отказа бюджет **строго 0** (chaos-тест раз в неделю). Для сценария полной потери дата-центра (DR) допустима потеря 0.001% сообщений за 30 суток: 45 млн сообщений/сутки * 30 суток * 0,001% = **13 500 сообщений за 30 суток**. |
| **Eventual согласованность (presence)** | PresenceUpdated доставлен подписанным контактам по WebSocket не позднее 3 секунд после события (измеряется на Gateway). | 99.9% событий доставлены контактам за <= 3 секунд, окно 30 суток. | 0.1% событий. При 10 млн смен статуса/сутки (115.7 RPS) за 30 суток 300 млн событий; 0.1% = **300 000 опоздавших доставок за 30 суток**. |
| **Строгая согласованность (Read-your-writes)** | Отправитель видит свое отправленное сообщение сразу после ACK (оптимистичный UI). | 100% запросов за 30 суток. | **0 ошибок**. Нарушение считается инцидентом. Проверяется e2e-тестами. *(Примечание: для истории применяется Eventual Consistency из-за кэша, что не конфликтует с данным SLO отправителя).* |
| **Доставка онлайн (freshness)** | Сообщение доставлено онлайн-получателю по WebSocket не позднее 1 секунды после отправки. | 99.9% сообщений доставлены за <= 1 секунды, окно 30 суток. | 0.1% от онлайн-трафика S1 и S4. При (1971.5 RPS): 1971.5 * 86400 * 30 * 0.001 ~= **5.1 млн опоздавших доставок в месяц**. |
| **Latency S1 (ACK отправителю)** | Время от запроса до серверного ACK <= 300 мс. Доставка получателю учитывается отдельным SLO "Доставка онлайн". | 99% запросов <= 300 мс, окно 30 суток. | 1% запросов. При 463 RPS: 463 * 86400 * 30 * 0.01 ~= **12 млн медленных запросов**. |
| **Latency S2 (история)** | Время ответа Gateway <= 800 мс. | 99% запросов <= 800 мс, окно 30 суток. | 1% запросов. При 116 RPS: 116 * 86400 * 30 * 0.01 ~= **3 млн медленных запросов**. |
| **Latency S3 (ACK отправителю)** | Время ответа Gateway на heartbeat/typing <= 500 мс. Доставка статуса контактам учитывается SLO Eventual. | 99% запросов <= 500 мс, окно 30 суток. | 1% запросов. При 2000 RPS: 2000 * 86400 * 30 * 0.01 ~= **51.8 млн медленных запросов**. |
| **Latency S4 (группа)** | Время от запроса до серверного ACK <= 1200 мс. | 99% запросов <= 1200 мс, окно 30 суток. | 1% запросов. При 58 RPS: 58 * 86400 * 30 * 0.01 ~= **1.5 млн медленных запросов**. |
| **Геораспределенность** | Персональные данные хранятся строго в регионе пользователя. | 100% сообщений за всё время. | **Строго 0**. Проверяется ежедневным аудитом конфигурации и тестами маршрутизации GeoDNS. |

SLO Latency S1 и S3 измеряют только ACK отправителю; доставка получателю/контактам измеряется отдельными SLO "Доставка онлайн (freshness)" и "Eventual согласованность (presence)".

## 8. Перечень метрик и источников (METRICS)

Каждый контейнер со схемы C4 имеет набор метрик для проверки SLO или диагностики. Точки измерения отмечены на схеме (M1-M8).

| Контейнер | Что измеряем и зачем | Метрика | Источник | SLO |
| :--- | :--- | :--- | :--- | :--- |
| **Gateway (M1)** | Входящий HTTP RPS, коды ошибок, задержка HTTP-запросов | `envoy_http_downstream_rq_xx`, `envoy_http_downstream_rq_time` | Прокси (Envoy) | Доступность 99.9%, Latency S2, S5 |
| **Gateway (M1)** | **Задержка доставки сообщений по WebSocket** | `ws_message_delivery_latency_seconds` | Приложение (WS handler) | **Доставка онлайн (freshness)** |
| **Gateway (M1)** | Количество активных WS-сессий | `ws_active_connections` | Приложение | Диагностика |
| **Gateway (M1)** | Ошибки валидации JWT | `jwt_validation_errors_total` | Приложение | Доступность (косвенно) |
| **Gateway (M1)** | Задержка доставки PresenceUpdated подписчикам по WebSocket | `presence_delivery_latency_seconds` | Приложение (WS handler) | Eventual согласованность (presence) |
| **Gateway (M1)** | Задержка ответа (ACK) на входящие WS-фреймы (send_message, heartbeat, typing) | `ws_request_duration_seconds` | Приложение (WS handler) | Latency S1 (ACK отправителю), Latency S3 (ACK отправителю) |
| **Message Service (M2)** | RPS, ошибки, latency gRPC | `grpc_server_handled_total`, `grpc_server_handling_seconds` | Приложение | Latency S1, S4 |
| **Message Service (M2)** | Успешные записи сообщений | `messages_saved_total` | Приложение | Durability |
| **Message Service (M2)** | Ошибки дедупликации (конфликты ключей) | `idempotency_conflict_total` | Приложение | Диагностика |
| **History Service (M2)** | Эффективность кэша | `history_cache_hit_ratio` | Приложение | Latency S2 |
| **History Service (M2)** | Время чтения из Cassandra | `cassandra_read_latency_ms` | Приложение | Latency S2 |
| **Presence Service (M2)** | Количество обновлений статуса (смены online/typing/offline), используется для расчёта объёма событий | `presence_status_updates_total` | Приложение | Диагностика (объём событий для бюджета Eventual) |
| **Presence Service (M2)** | Количество обработанных heartbeat (для диагностики) | `presence_heartbeats_total` | Приложение | Диагностика |
| **Delivery Worker (M2)** | Отставание от Kafka | `kafka_consumer_lag` | Экспортер (Kafka Exporter) | Latency S4 (асинхронная часть) |
| **Delivery Worker (M2)** | Успешные WS-доставки / переходы в Push | `delivery_success_total`, `delivery_push_fallback_total` | Приложение | Доставка онлайн |
| **Notification Service (M2)** | Ошибки внешнего API (rate limits, bad tokens) | `push_send_errors_total` | Приложение | Доступность push-ветки |
| **Moderation Service (M2)** | Количество удалений | `messages_deleted_total` | Приложение | S5 (по факту выполнения) |
| **Chat Service (M2)** | Кэш участников, ошибки БД | `chat_members_cache_hit_ratio`, `pg_query_errors_total` | Приложение | S4, Доступность |
| **PostgreSQL (M4)** | Нагрузка, блокировки, размер БД | `pg_stat_activity_count`, `pg_locks_count` | Экспортер (`postgres_exporter`) | Durability (RPO=0) |
| **Cassandra (M5)** | Latency p99 на чтение/запись, таймауты | `cassandra_table_latency`, `cassandra_read_timeouts` | Экспортер (`cassandra_exporter`) | Latency S1, S2 |
| **Cassandra (M5)** | Размер партиций (риск hot partition) | `cassandra_table_partition_size` | Экспортер (`cassandra_exporter`) | Диагностика |
| **Redis (M6)** | Hit/Miss ratio, latency, память | `redis_keyspace_hits_total`, `redis_commands_duration_seconds` | Экспортер (`redis_exporter`) | Latency S2, S3 |
| **Kafka (M3)** | Отставание консьюмеров, недореплицированные партиции | `kafka_consumergroup_lag`, `kafka_underreplicated_partitions` | Экспортер (Kafka Exporter) | Latency S4 (fan-out) |
| **OIDC Provider (M7)** | Время ответа, ошибки проверки | `oidc_validation_errors_total`, `http_client_request_duration_seconds` | Приложение + API провайдера | Доступность |
| **Push Provider (M8)** | Ошибки отправки (429, 503), latency | `push_provider_rate_limit_errors`, `push_send_latency` | API провайдера + Приложение | Доставка push (S1, S4 офлайн) |
| **Проверка без метрики** | Тест переключения зоны (failover) с проверкой RPO=0 | `chaos_test_zone_failover` | Автоматический chaos-тест (**раз в неделю**) | Durability |
| **Проверка без метрики** | Аудит конфигурации GeoDNS и БД на предмет размещения данных в регионе | `geo_region_audit` | Скрипт аудита (**ежедневно**) | Геораспределенность |
| **Проверка без метрики** | E2E-проверка read-your-writes: после ACK отправитель сразу видит сообщение в истории/чате | `e2e_read_your_writes_test` | Автоматический e2e-тест (раз в 5 минут) | Строгая согласованность (Read-your-writes) |

