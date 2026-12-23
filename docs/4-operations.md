# ДЗ#4. Управление трафиком, доставка и наблюдаемость

Отчёт продолжает проект мессенджера из ДЗ#1-ДЗ#3. Используются НФТ из `docs/1-requirements.md`, таблицы CONTRACTS, BUDGET, SLO и METRICS из `docs/2-architecture.md`, инфраструктура и Helm-чарты из ДЗ#3.

## 1. Управление трафиком через Istio

В чарт `deploy/messenger` добавлены шаблоны Istio в `deploy/messenger/templates/istio/`:

- `gateway.yaml` - входной `Gateway` (селектор `istio: ingress`, порт 80). Метка соответствует подам шлюза ДЗ#3: релиз `istio-ingress` чарта `gateway` 1.22.0 (`infra/platform/istio.tf`) без переопределения `labels` формирует `selectorLabels` как `app: istio-ingress` и `istio: ingress` (имя релиза с отброшенным префиксом `istio-`). Это проверяется рендером: `helm template istio-ingress <чарт gateway> -n istio-system` -> `istio: ingress`.
- `virtualservices.yaml` - входной маршрут `ingress-to-gateway` и mesh-маршруты для связей 3a, 3b, 4, 5a/5b, 6a/6b, 7, 16, 17.
- `destinationrule.yaml` - `DestinationRule` для `message-service` (балансировка, пул соединений, outlierDetection).
- `peerauthentication.yaml` - строгий mTLS: общая политика `STRICT` и отдельные политики с селектором, исключающие только порт метрик приложений 9099.
- `envoyfilter-retry-backoff.yaml` - паузы перед повтором из BUDGET для каждого mesh-маршрута (`retry_back_off`).

Ресурсы Istio включены в обоих окружениях: `global.istio.enabled: true` задан в базовых `values.yaml` и не переопределяется в `values-dev.yaml`/`values-prod.yaml`.

**Входной трафик (связь 1).** В `VirtualService ingress-to-gateway` заданы таймауты по путям и `retries.attempts: 0`: повторы выполняет клиент, дублирование повторов в Istio исключено. Пути соответствуют полным путям OpenAPI: `servers.url` спеки - `https://api.messenger.local/v1`, поэтому маршруты используют префикс `/v1` (`/v1/chats/{chat_id}/messages`, `/v1/chats/{chat_id}/history`, `/v1/chats/{chat_id}/typing`, `/v1/presence/`, `/v1/chats`, `/v1/messages/{message_id}/receipt`, `/v1/messages/{message_id}`). Отдельный маршрут `ws-upgrade` обслуживает WSS-эндпоинт `/ws` (AsyncAPI: `wss://api.messenger.local/ws`) с `timeout: 0s`: WebSocket-соединение долгоживущее, и конечный таймаут маршрута (например, 500 мс у `default`) разрывал бы сессии главного сценария. Для внутренних mesh-вызовов повторы выполняет Istio; gRPC-клиенты приложений настраиваются без собственных повторов.

**Паузы перед повтором.** Ограничение Istio: в `HTTPRetry` нет поля `backoff`. В `VirtualService` заданы `attempts`, `perTryTimeout`, `retryOn`; паузы из BUDGET настроены ресурсом `EnvoyFilter retry-backoff`: для каждого маршрута с повторами MERGE-патч (`applyTo: HTTP_ROUTE`, `context: SIDECAR_OUTBOUND`, матч по `vhost.name` и `route.name`) добавляет в `retry_policy` поле `retry_back_off` с `base_interval = max_interval = пауза из BUDGET` (10 мс для 3a/4/6a/6b/7/16, 5 мс для 3b/5a/5b, 20 мс для 17). Без патча Envoy использовал бы базовый интервал 25 мс (`upstream.base_retry_backoff_ms`) и максимум 10xbase. Envoy применяет fully jittered exponential backoff: фактическая пауза - случайная величина, не превышающая `base_interval` (при `max_interval = base_interval` рост отключён), поэтому худший случай равен паузе из BUDGET и укладывается в формулу `n*t + (n−1)*p`.

Таймауты связей уточнены относительно черновой декомпозиции BUDGET ДЗ#2 так, чтобы бюджет синхронного вызова покрывал вложенную работу сервиса: например, 550 мс на GW->HS покрывают до 400 мс чтения Cassandra при промахе кэша, а 100 мс на GW->MS - работу MS с PG/Cassandra/Kafka (~70 мс). Для всех маршрутов `n*t + (n−1)*p <= timeout <= бюджета связи`, а суммы по сценариям остаются в пределах p99-целей ДЗ#1 (S1: 50+5+100+50 = 205 < 300 мс; S2: 50+550+100 = 700 < 800 мс).

### 1.1. MAPPING

| Связь | Операция и идемпотентность | Бюджет, таймаут, попытки и пауза | Ресурс и маршрут | timeout | retries |
| --- | --- | --- | --- | --- | --- |
| 3a | MessageService.SendMessage (идемпотентна, client_msg_id) | 100 мс; 2 попытки x 40 мс, пауза 10 мс (90 мс) | VirtualService `message-service`, маршрут `send-message-3a` | 100ms | attempts: 1, perTryTimeout: 40ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 10ms - EnvoyFilter `retry-backoff` |
| 3b | MessageService.DeliveryReceipt (идемпотентна по message_id+state) | 50 мс; 2 попытки x 20 мс, пауза 5 мс (45 мс) | VirtualService `message-service`, маршрут `delivery-receipt-3b` | 50ms | attempts: 1, perTryTimeout: 20ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 5ms - EnvoyFilter `retry-backoff` |
| 4 | HistoryService.GetHistory (идемпотентна, чтение) | 550 мс; 2 попытки x 250 мс, пауза 10 мс (510 мс) | VirtualService `history-service`, маршрут `get-history-4` | 550ms | attempts: 1, perTryTimeout: 250ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 10ms - EnvoyFilter `retry-backoff` |
| 5a | PresenceService.Heartbeat (идемпотентна, SETEX) | 40 мс; 2 попытки x 15 мс, пауза 5 мс (35 мс) | VirtualService `presence-service`, маршрут `presence-5a-5b` | 40ms | attempts: 1, perTryTimeout: 15ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 5ms - EnvoyFilter `retry-backoff` |
| 5b | PresenceService.TypingIndicator (идемпотентна, SETEX) | 40 мс; 2 попытки x 15 мс, пауза 5 мс (35 мс) | VirtualService `presence-service`, маршрут `presence-5a-5b` | 40ms | attempts: 1, perTryTimeout: 15ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 5ms - EnvoyFilter `retry-backoff` |
| 6a | ChatService.CreateChat (идемпотентна, x-idempotency-key) | 100 мс (принято по аналогии с 16, в BUDGET ДЗ2 отдельно не выделялось); 2 попытки x 40 мс, пауза 10 мс (90 мс) | VirtualService `chat-service`, маршрут `chat-6a-6b` | 100ms | attempts: 1, perTryTimeout: 40ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 10ms - EnvoyFilter `retry-backoff` |
| 6b | ChatService.GetChatMembers (идемпотентна, чтение) | 100 мс (по аналогии с 16); 2 попытки x 40 мс, пауза 10 мс (90 мс) | VirtualService `chat-service`, маршрут `chat-6a-6b` | 100ms | attempts: 1, perTryTimeout: 40ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 10ms - EnvoyFilter `retry-backoff` |
| 7 | ModerationService.DeleteMessage (идемпотентна, UPDATE) | 300 мс; 2 попытки x 120 мс, пауза 10 мс (250 мс) | VirtualService `moderation-service`, маршрут `delete-message-7` | 300ms | attempts: 1, perTryTimeout: 120ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 10ms - EnvoyFilter `retry-backoff` |
| 16 | ChatService.GetChatMembers (идемпотентна, чтение) | 100 мс; 2 попытки x 40 мс, пауза 10 мс (90 мс) | VirtualService `chat-service`, маршрут `get-chat-members-16` (match по sourceLabels `app: delivery-worker`) | 100ms | attempts: 1, perTryTimeout: 40ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream; backoff: 10ms - EnvoyFilter `retry-backoff` |
| 17 | GatewayService.DeliverMessage (идемпотентна по message_id+recipient_id; NOT_FOUND - офлайн, не повторять) | 200 мс; 2 попытки x 80 мс, пауза 20 мс (180 мс) | VirtualService `gateway-from-dw`, маршрут `deliver-message-17` | 200ms | attempts: 1, perTryTimeout: 80ms, retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream (без not-found); backoff: 20ms - EnvoyFilter `retry-backoff` |

Связь 1 (Client -> Gateway): настроена в `VirtualService ingress-to-gateway`, таймауты по путям, `retries.attempts: 0` (повторяет клиент, дублирования нет); WSS-маршрут `ws-upgrade` - `timeout: 0s`, `attempts: 0`. Связи вне mesh: 2 (OIDC) и 21 (Push) - таймауты и повторы заданы в приложении (Gateway/NS) по BUDGET ДЗ2; БД/Redis/Kafka и асинхронные связи - вне Istio, повторы в продюсерах/консьюмерах и DLQ.

В колонке retries значение backoff - пауза из BUDGET, заданная не полем VirtualService (в `HTTPRetry` его нет), а патчем EnvoyFilter `retry-backoff` для маршрута с тем же именем (`retry_back_off.base_interval = max_interval`). Дефолтный базовый интервал Envoy 25 мс переопределён для всех маршрутов с повторами.

### 1.2. POOL (сервис `message-service`)

| Поле | Значение | Влияние на запросы при нагрузке или отказе |
| --- | --- | --- |
| trafficPolicy.loadBalancer.simple | LEAST_REQUEST | При нагрузке запросы идут на под с наименьшим числом активных запросов, что снижает tail latency и не допускает накопления очереди на медленном поде. |
| trafficPolicy.connectionPool.http.http2MaxRequests | 1000 | Лимит действует на **вызывающем Envoy** (sidecar или ingress): у каждого вызывающего прокси свой независимый счётчик, **общий для всех подов-адресатов** upstream-кластера `message-service`, а не лимит на каждый под. Ограничивает суммарное число одновременных активных HTTP/2 (gRPC) запросов к сервису. При переполнении вызывающий Envoy завершает запрос **локальным ответом 503** (response flag UO) без обращения к апстриму; перенаправление на другой под не гарантировано и не выполняется - сброс по overflow Envoy не повторяет даже при заданном `retryOn`. Для gRPC-клиента локальный 503 выглядит как UNAVAILABLE; отказ доходит до внешнего клиента, и повтор выполняет клиент по контракту связи 1. |
| trafficPolicy.outlierDetection.consecutive5xxErrors | 5 (при interval: 10s, baseEjectionTime: 30s, maxEjectionPercent: 50) | При отказе экземпляра (5 ошибок 5xx подряд, включая gRPC unavailable) под временно исключается из балансировки на 30s; запросы уходят на здоровые поды. Через 30s под возвращается в пул. |

## 2. Доставка через Argo CD

Манифесты находятся в `deploy/argocd/`:

- `projects.yaml` - три `AppProject`: `messenger-apps` (приложения и Istio-ресурсы в namespace `messenger`), `messenger-monitoring` (ServiceMonitor, PodMonitor, PrometheusRule в `monitoring`), `messenger-telemetry` (Telemetry в `istio-system`);
- `applications.yaml` - `Application` для dev и prod приложений, мониторинга и Telemetry.

**Репозиторий.** Во всех `Application` (`repoURL`) и `AppProject` (`sourceRepos`) указан реальный репозиторий проекта с веткой ДЗ4: `https://github.com/Aizenlort/Highloaded_Systems.git`, `targetRevision: DZ4`. Других репозиториев проекты не разрешают.

**Стратегия синхронизации.** В обоих окружениях включены `automated` sync и `selfHeal: true`. Различие в `prune`: в dev `prune: true` (удаление лишних ресурсов при рефакторинге), в prod `prune: false` (защита от случайного удаления). Ревизия одинаковая (`DZ4`) - окружения собираются из одних чартов, различаются только файлами значений (`values-dev.yaml` / `values-prod.yaml`). Кластеры условные: dev - in-cluster, prod - `https://prod.k8s.example.com`.

**Взаимодействие с HPA.** В `Application` добавлены `ignoreDifferences` для `apps/Deployment` по `/spec/replicas` и `syncOptions: RespectIgnoreDifferences=true`. Argo CD не перезаписывает число реплик, которым управляет HPA, но продолжает исправлять другие дрейфы через `selfHeal`.

**Доставка мониторинга.** Отдельный `AppProject messenger-monitoring` и `Application monitoring-dev/prod` с `directory.recurse: true` по пути `monitoring`. Правила оформлены как `PrometheusRule` (CRD), а не как обычный файл с `groups:`; поэтому обычный файл правил не применяется как манифест Kubernetes.

**Наименьшие привилегии.** `AppProject` ограничивает `sourceRepos`, `destinations` (кластеры и namespace) и whitelist видов ресурсов. В `messenger-apps` разрешены только виды, которые реально создаёт чарт: Deployment, Service, HorizontalPodAutoscaler, PodDisruptionBudget, VirtualService, DestinationRule, Gateway, PeerAuthentication, EnvoyFilter; из cluster-ресурсов - только Namespace (нужен для `CreateNamespace=true`). Виды ConfigMap/Secret/ServiceAccount, не создаваемые чартом, не разрешены. Проект `messenger-telemetry` разрешает только namespace `istio-system` и вид `telemetry.istio.io/Telemetry`, что требуется для доставки Telemetry шлюза.

## 3. Сбор метрик

### 3.1. SCRAPE

| Источник | Вид и имя ресурса сбора | Селектор | Порт | Путь | interval |
| --- | --- | --- | --- | --- | --- |
| Входной шлюз Istio (поды релиза `istio-ingress`) - метрики шлюза | PodMonitor `istio-ingressgateway` (namespace `monitoring`) | `istio: ingress` (namespace `istio-system`) | `http-envoy-prom` (15090) | /stats/prometheus | 15s |
| Приложения (`gateway`, `message-service`, `presence-service`, `history-service`, `delivery-worker`, `notification-service`, `chat-service`, `moderation-service`) - метрики приложений | ServiceMonitor `messenger-apps` (namespace `monitoring`) | `app in (gateway, message-service, presence-service, history-service, delivery-worker, notification-service, chat-service, moderation-service)` (namespace `messenger`) | `http-metrics` (9099) | /metrics | 15s |
| Прокси Istio (sidecar `istio-proxy`) в подах приложений - метрики прокси Istio | PodMonitor `istio-proxy` (namespace `monitoring`) | `app in (gateway, message-service, presence-service, history-service, delivery-worker, notification-service, chat-service, moderation-service)` (namespace `messenger`) | `http-envoy-prom` (15090) | /stats/prometheus | 15s |

Обработчики очередей (`delivery-worker`, `notification-service`, а также `gateway` как консьюмер) входят в список приложений и собираются теми же ServiceMonitor/PodMonitor. Порт `http-envoy-prom` - именованный порт 15090, который объявляет внедрённый контейнер `istio-proxy` (и под шлюза); используется имя порта, а не номер, чтобы селектор совпадал с манифестами.

### 3.2. Обоснование интервала

Самое короткое окно `rate` в правилах - 5 минут (короткое окно burn-rate алерта). При интервале 15s в окно 5m попадает `5m / 15s = 20` измерений, что больше требуемых 4. Интервал 15s выбран как компромисс между точностью и нагрузкой на Prometheus; в dev и prod используется одинаковый интервал.

### 3.3. Как Prometheus находит источники

Prometheus Operator (kube-prometheus-stack) выбирает ServiceMonitor и PodMonitor по метке `release: kube-prometheus-stack` (значения `serviceMonitorSelectorNilUsesHelmValues: true` и `podMonitorSelectorNilUsesHelmValues: true`). Все ресурсы сбора имеют эту метку и лежат в namespace `monitoring`. Внутри ресурсов `namespaceSelector.matchNames` указывает, где искать Service или Pod: `messenger` для приложений и sidecar, `istio-system` для шлюза. Далее Prometheus скрейпит выбранные объекты по указанному порту и пути.

### 3.4. Доступ при строгом mTLS и отсутствие двойного сбора

Политика `default-strict` без селектора задаёт `STRICT` для всех workload'ов namespace `messenger` без исключений портов. STRICT задан на уровне namespace приложений, а не всего mesh: mesh-wide политика требовала бы mTLS и от внешних клиентов на входном шлюзе, что несовместимо с HTTPS/WSS из интернета. Исключение для порта метрик приложений 9099 задано отдельными политиками `metrics-mtls-<service>` с селектором `app: <service>` и `portLevelMtls: 9099 -> DISABLE` - port-level настройки применяются только при наличии селектора. Порт 15090 (метрики Envoy) исключения не требует: он обслуживается самим istio-proxy и исключён из перехвата iptables (вместе с 15020/15021), Prometheus скрейпит его по HTTP напрямую; в `istio-system` политик STRICT нет, поэтому метрики шлюза также доступны. Остальной трафик приложений защищён строгим mTLS.

Двойной сбор исключён: ServiceMonitor `messenger-apps` собирает порт 9099 (метрики приложений), PodMonitor `istio-proxy` и PodMonitor `istio-ingressgateway` - порт 15090 (чистые метрики Envoy). Это разные объекты и разные наборы рядов. Сбор с порта 15020 (merged-метрики pilot-agent, включающие метрики приложения) не используется, чтобы не дублировать ряды ServiceMonitor. Метрики очередей, хранилищ и экспортёров в задание не входят и не собираются.

## 4. Показатели доступности и задержки (SLI)

**Выбор сценария.** Выбран сценарий **S2 (загрузка истории переписки)** и два SLO из таблицы SLO ДЗ2: доступность 99.9% и задержка p99 < 800 мс за 30 суток. S2 измерим на входном шлюзе: по контракту 1b это HTTPS GET `/v1/chats/{chat_id}/history`. Главный сценарий S1 для SLI задержки не подходит: SendMessage идёт по WSS (контракт 1a), кадры WebSocket не являются HTTP-запросами и не отражаются в `istio_requests_total`/`istio_request_duration_milliseconds_bucket` (виден только upgrade-запрос). Условие ДЗ4 допускает выбор измеримого сценария - использовано это.

**Замена метрик.** В METRICS ДЗ2 для Gateway были указаны `envoy_http_downstream_rq_xx` и `envoy_http_downstream_rq_time`. По условию ДЗ4 используются метрики входного шлюза Istio: `istio_requests_total` и `istio_request_duration_milliseconds_bucket`. Замена зафиксирована здесь.

**Выделение трафика.** Базовый фильтр - `reporter="source"`, `source_workload="istio-ingress"`, `destination_service_name="gateway"`, `destination_service_namespace="messenger"`. Фильтр по reporter/source_workload оставляет только метрики входного шлюза: без него каждый запрос учитывался бы дважды (метрики ingress как source и sidecar приложения как destination), а в знаменатель попадали бы mesh-вызовы Delivery Worker -> Gateway (связь 17).

- **Доступность (допущение).** SLI доступности считается по всему клиентскому трафику входного шлюза (все сценарии). Это точно соответствует определению SLO доступности в ДЗ2 ("запросы к Gateway не завершаются кодами 5xx или сетевым таймаутом"), а сценарий S2 покрыт этим SLO как часть трафика шлюза. Допущение зафиксировано.
- **Задержка S2.** Трафик сценария выделяется меткой `scenario="s2_get_history"`. Метка добавляется через Telemetry `deploy/telemetry-gateway/telemetry.yaml` (селектор `istio: ingress`, tagOverrides для REQUEST_COUNT и REQUEST_DURATION) CEL-выражением, нормализующим путь до шаблона без ID: `request.url_path.matches('^/v1/chats/[^/]+/history$') ? 's2_get_history' : 'other'`. Кардинальность ограничена двумя значениями; конкретные chat_id в метки не попадают. WSS-upgrade и прочие запросы получают `scenario="other"` и не загрязняют SLI задержки (длительность WSS-соединения не является задержкой запроса).

**Бакет задержки.** Порог SLO - 800 мс. В стандартных бакетах Istio нет границы 800 мс; ближайший меньший бакет - 500 мс. Он выбран; SLI получается более строгим (доля запросов <= 500 мс вместо <= 800 мс). В таблице SLI в колонке "Бакет" указано 500.

### 4.1. SLI

| НФТ из ДЗ#1 | SLO и окно | Бюджет ошибок | Ряд и файл правил | Бакет | Алерт | Окна и порог алерта | severity |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Доступность 99.9% | >= 99.9% успешных запросов Gateway за скользящие 30 суток (покрывает S2) | 0.1% (~ 6.86 млн ошибок в месяц при среднем 2647 RPS, ДЗ2) | `sli:gateway_availability:ratio_30d` в `monitoring/rules/sli-recording.yaml` | - | GatewayAvailabilityBurnRateHigh | long 1h, short 5m, threshold 14.4 (скорость расходования в 14.4 раза выше допустимой) | page |
| Latency S2 p99 < 800 мс | 99% запросов S2 <= 800 мс за скользящие 30 суток | 1% (~ 3 млн медленных запросов в месяц при среднем 116 RPS, ДЗ2) | `sli:s2_latency_good:ratio_30d` в `monitoring/rules/sli-recording.yaml` | 500 (ближайший меньший к 800) | S2LatencyBurnRateHigh | long 1h, short 5m, threshold 14.4 | page |

Recording rules считают долю хороших событий за полное окно 30 суток через `increase(...[30d])`: для доступности - good/total по `response_code!~"5.."`, для задержки - bucket `le="500"` / count по трафику S2. Промежуточные ряды (`sli:gateway_requests:increase_30d`, `sli:gateway_good_requests:increase_30d`, `sli:s2_latency_good:increase_30d`, `sli:s2_latency_total:increase_30d`) определены в том же файле.

### 4.2. Срок хранения

В prod `retention: 31d` (покрывает 30-суточное окно SLO с запасом), в dev `retention: 7d`. Диск Prometheus в prod - 100Gi. Расчёт: при интервале 15s за 30 суток одна серия даёт 172 800 точек; при ~30-50 тыс. активных серий это ~5-9 млрд точек, с учётом сжатия и индексов ~10-25 ГБ, что укладывается в 100Gi с запасом.

## 5. Оповещения о расходовании бюджета ошибок

Правила находятся в `monitoring/rules/burn-rate-alerts.yaml`. Для каждого SLO настроен один burn-rate алерт с двумя окнами (long 1h, short 5m) и общим порогом 14.4; алерт срабатывает, когда скорость расходования превышает порог **одновременно** в обоих окнах (`and`). Порог 14.4 соответствует скорости, при которой за 1 час сгорает 2% бюджета 30-суточного окна (14.4 x 1/720 ~ 0.02) - стандартный page-порог multiwindow burn-rate. Severity `page`. В аннотациях указаны сценарий (S2, загрузка истории) и показатель (доступность или задержка).

Алерты вычисляются напрямую по исходным метрикам шлюза с теми же фильтрами, что и recording rules (`reporter="source"`, `source_workload="istio-ingress"`, `destination_service_name="gateway"`, `destination_service_namespace="messenger"`; для задержки дополнительно `scenario="s2_get_history"`, `le="500"`), в окнах 1h и 5m. Зависимостей от неопределённых recording rules нет.

**Проверка срабатывания.** На отказе: при доле 5xx 2% скорость расходования бюджета доступности = 0.02 / 0.001 = 20 > 14.4 в обоих окнах -> `GatewayAvailabilityBurnRateHigh` срабатывает. На задержке: при доле запросов S2 медленнее 500 мс 20% скорость = 0.20 / 0.01 = 20 > 14.4 в обоих окнах -> `S2LatencyBurnRateHigh` срабатывает. Фильтры совпадают с контрактом 1b (HTTPS GET истории) и ловят реальный трафик сценария.

Правила оформлены как `PrometheusRule` с меткой `release: kube-prometheus-stack` в namespace `monitoring`. Prometheus Operator выбирает `PrometheusRule` по этой метке (аналогично ServiceMonitor/PodMonitor). После синхронизации Argo CD правила автоматически загружаются в Prometheus. Обычный файл с `groups:` как манифест Kubernetes не применяется; используется CRD `PrometheusRule`.

## 6. Локальная проверка

### 6.1. Инструменты и версии

- Terraform v1.5+ (или OpenTofu v1.6+)
- Helm v3.16+ (используется флаг `--skip-schema-validation`)
- kubeconform v0.6.7+
- promtool (Prometheus 2.x)
- python3 + PyYAML (для извлечения `spec` из PrometheusRule)
- curl, tar (для загрузки релизного архива Istio)
- Схемы Kubernetes: 1.30.0
- Схемы CRD: `https://raw.githubusercontent.com/datreeio/CRDs-catalog/main` (шаблон `{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json`)

### 6.2. Команды из корня репозитория

Все проверки собраны в `Makefile`. Запуск одной командой:

```bash
make validate-all
```

В Makefile заданы `SHELL := /bin/bash` и `.SHELLFLAGS := -e -o pipefail -c`, чтобы падение `helm template` в конвейере `helm | kubeconform` не маскировалось кодом возврата последней команды. Цели по отдельности:

```bash
make validate-tf
make validate-tf-platform
make validate-apps
make validate-argocd
make validate-monitoring
make validate-rules
make validate-telemetry
make validate-istio
```

Если нужно запустить вручную, сначала задаём переменные:

```bash
export K8S_VERSION=1.30.0
export CRDS=https://raw.githubusercontent.com/datreeio/CRDs-catalog/main
```

**Helm-чарты приложений (dev и prod).** Рендер с `-n messenger`, чтобы совпадать с namespace деплоя Argo CD (важно для имён vhost в EnvoyFilter):

```bash
helm lint deploy/messenger -f deploy/messenger/values-dev.yaml
helm lint deploy/messenger -f deploy/messenger/values-prod.yaml

helm template messenger deploy/messenger -n messenger -f deploy/messenger/values-dev.yaml | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"

helm template messenger deploy/messenger -n messenger -f deploy/messenger/values-prod.yaml | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
```

**Манифесты Argo CD:**

```bash
kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  deploy/argocd/projects.yaml deploy/argocd/applications.yaml
```

**Манифесты мониторинга (сбор метрик и правила):**

```bash
kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  monitoring/scrape/podmonitor-ingress.yaml \
  monitoring/scrape/podmonitor-istio-proxy.yaml \
  monitoring/scrape/servicemonitor-apps.yaml \
  monitoring/rules/sli-recording.yaml \
  monitoring/rules/burn-rate-alerts.yaml
```

**Манифест Telemetry для входного шлюза:**

```bash
kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  deploy/telemetry-gateway/telemetry.yaml
```

**Правила Prometheus через `promtool` (извлекаем `spec` из `PrometheusRule`):**

```bash
python3 -c "import yaml,sys; print(yaml.safe_dump(yaml.safe_load(open('monitoring/rules/sli-recording.yaml'))['spec']))" | \
  promtool check rules /dev/stdin
python3 -c "import yaml,sys; print(yaml.safe_dump(yaml.safe_load(open('monitoring/rules/burn-rate-alerts.yaml'))['spec']))" | \
  promtool check rules /dev/stdin
```

**Terraform (облачная инфраструктура и платформа):**

```bash
(cd infra/terraform && terraform init -backend=false && terraform validate)
(cd infra/platform && terraform init -backend=false && terraform validate)
```

**Helm-релизы Istio (параметры из `infra/platform/istio.tf`).** Helm-репозиторий `istio-release.storage.googleapis.com` из сети исполнения отдаёт 403, поэтому те же официальные чарты берутся из релизного архива Istio на GitHub (версия 1.22.0, имена релизов и namespace - как в `istio.tf`). Архив скачивается один раз в `.cache/` (добавлен в `.gitignore`); в архиве чарт istiod лежит в `manifests/charts/istio-control/istio-discovery`.

```bash
export ISTIO_VERSION=1.22.0
export ISTIO_CACHE=.cache/istio-$ISTIO_VERSION
mkdir -p .cache
curl -fsSL "https://github.com/istio/istio/releases/download/$ISTIO_VERSION/istio-$ISTIO_VERSION-linux-amd64.tar.gz" \
  -o .cache/istio.tar.gz
tar -xz -f .cache/istio.tar.gz -C .cache && rm -f .cache/istio.tar.gz

helm template istio-base "$ISTIO_CACHE/manifests/charts/base" \
  --namespace istio-system --include-crds --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  -ignore-missing-schemas

helm template istiod "$ISTIO_CACHE/manifests/charts/istio-control/istio-discovery" \
  --namespace istio-system --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"

helm template istio-ingress "$ISTIO_CACHE/manifests/charts/gateway" \
  --namespace istio-system --kube-version "$K8S_VERSION" \
  --skip-schema-validation --set service.type=LoadBalancer | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
```

Для gateway используется `--skip-schema-validation`: в релизном архиве `values.yaml` чарта обёрнут в ключ `defaults` (исходная форма для istioctl; release-builder разворачивает её при публикации в Helm-репозиторий), а `values.schema.json` ожидает плоскую форму. Флаг пропускает проверку схемы значений, `--set service.type=LoadBalancer` возвращает ключевое значение, скрытое обёрткой; остальные значения рендерятся шаблонами корректно. Имя релиза `istio-ingress` даёт метку пода `istio: ingress`, совпадающую с селектором Gateway.

**Чарт kube-prometheus-stack с обновлёнными values (изменён retention в `infra/platform/`):**

```bash
helm template kube-prometheus-stack kube-prometheus-stack \
  --repo https://prometheus-community.github.io/helm-charts \
  --version 58.2.1 --namespace monitoring \
  -f infra/platform/monitoring-values-dev.yaml \
  --include-crds --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -ignore-missing-schemas

helm template kube-prometheus-stack kube-prometheus-stack \
  --repo https://prometheus-community.github.io/helm-charts \
  --version 58.2.1 --namespace monitoring \
  -f infra/platform/monitoring-values-prod.yaml \
  --include-crds --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -ignore-missing-schemas
```

### 6.3. Изменения в infra/platform и повтор проверок из ДЗ#3

В `infra/platform/monitoring-values-prod.yaml` добавлен `retention: 31d`, в `monitoring-values-dev.yaml` - `retention: 7d`. В связи с изменением `infra/platform/` повторены проверки платформы из пункта 8 ДЗ#3 для всех релизов: `terraform validate` для `infra/platform`, а также `helm template` + строгая проверка `kubeconform` для `istio-base`, `istiod`, `istio-ingress` (чарты base/istiod/gateway, версия 1.22.0, namespace `istio-system`, имена релизов из `istio.tf`) и для `kube-prometheus-stack` с новыми values (`--include-crds --kube-version 1.30.0`).

### 6.4. Ограничения проверки

Все CR-экземпляры (VirtualService, DestinationRule, Gateway, PeerAuthentication, EnvoyFilter, Telemetry, ServiceMonitor, PodMonitor, PrometheusRule, Application, AppProject) и манифесты приложений прошли строгую проверку `kubeconform` со схемами CRD из `datreeio/CRDs-catalog`; пропусков среди них нет.

Флаг `-ignore-missing-schemas` используется только там, где схема отсутствует в каталоге: для `istio-base` с `--include-crds` пропускается единственный вид - `apiextensions.k8s.io/v1 CustomResourceDefinition` (14 определений CRD; схемы для самого вида CustomResourceDefinition нет ни в стандартном каталоге, ни в datreeio), и аналогично для определений CRD в выводе `kube-prometheus-stack`. Это не ослабляет проверку наших ресурсов. Для gateway `--skip-schema-validation` обходит проверку `values.schema.json` самого чарта (обёртка `defaults` в архиве), не влияя на строгую проверку отрендеренных манифестов. `promtool check rules` прошёл для обоих файлов правил (6 и 2 правила соответственно).
