# ДЗ#4. Управление трафиком, доставка и наблюдаемость

Отчёт продолжает проект мессенджера из ДЗ#1-ДЗ#3. Используются НФТ из `docs/1-requirements.md`, таблицы CONTRACTS, BUDGET, SLO и METRICS из `docs/2-architecture.md`, инфраструктура и Helm-чарты из ДЗ#3.

## 1. Управление трафиком через Istio

В чарт `deploy/messenger` добавлены шаблоны Istio в `deploy/messenger/templates/istio/`:
- `gateway.yaml` - входной `Gateway` (селектор `istio: ingressgateway`, порт 80);
- `virtualservices.yaml` - входной маршрут `ingress-to-gateway` и mesh-маршруты для связей 3a, 3b, 4, 5a/5b, 6a/6b, 7, 16, 17;
- `destinationrule.yaml` - `DestinationRule` для `message-service` (балансировка, пул соединений, outlierDetection);
- `peerauthentication.yaml` - строгий mTLS с исключением портов метрик 9099, 15090.

Для входного трафика (связь 1) в `VirtualService ingress-to-gateway` заданы таймауты по путям (300ms / 800ms / 500ms / 1500ms) и `retries.attempts: 0`: повторы выполняет клиент, дублирование повторов в Istio исключено. Для внутренних mesh-вызовов повторы выполняет Istio; gRPC-клиенты приложений настраиваются без собственных повторов.

Ограничение Istio: в `HTTPRetry` нет поля `backoff`. В манифестах заданы `attempts`, `perTryTimeout`, `retryOn`; пауза из BUDGET указана в таблице MAPPING, фактический базовый интервал Envoy по умолчанию 25 мс (при необходимости настраивается через EnvoyFilter).

### 1.1. MAPPING

| Связь | Операция и идемпотентность | Бюджет, таймаут, попытки и пауза | Ресурс и маршрут | timeout | retries |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 3a | `MessageService.SendMessage` (идемпотентна, client_msg_id) | 100 мс; 2 попытки x 40 мс, пауза 10 мс (90 мс) | VirtualService `message-service`, маршрут `send-message-3a` | `100ms` | `attempts: 1`, `perTryTimeout: 40ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 10ms` |
| 3b | `MessageService.DeliveryReceipt` (идемпотентна по message_id+state) | 50 мс; 2 попытки x 20 мс, пауза 5 мс (45 мс) | VirtualService `message-service`, маршрут `delivery-receipt-3b` | `50ms` | `attempts: 1`, `perTryTimeout: 20ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 5ms` |
| 4 | `HistoryService.GetHistory` (идемпотентна, чтение) | 550 мс; 2 попытки x 250 мс, пауза 10 мс (510 мс) | VirtualService `history-service`, маршрут `get-history-4` | `550ms` | `attempts: 1`, `perTryTimeout: 250ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 10ms` |
| 5a | `PresenceService.Heartbeat` (идемпотентна, SETEX) | 40 мс; 2 попытки x 15 мс, пауза 5 мс (35 мс) | VirtualService `presence-service`, маршрут `presence-5a-5b` | `40ms` | `attempts: 1`, `perTryTimeout: 15ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 5ms` |
| 5b | `PresenceService.TypingIndicator` (идемпотентна, SETEX) | 40 мс; 2 попытки x 15 мс, пауза 5 мс (35 мс) | VirtualService `presence-service`, маршрут `presence-5a-5b` | `40ms` | `attempts: 1`, `perTryTimeout: 15ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 5ms` |
| 6a | `ChatService.CreateChat` (идемпотентна, x-idempotency-key) | 100 мс (принято по аналогии с 16, в BUDGET ДЗ2 отдельно не выделялось); 2 попытки x 40 мс, пауза 10 мс | VirtualService `chat-service`, маршрут `chat-6a-6b` | `100ms` | `attempts: 1`, `perTryTimeout: 40ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 10ms` |
| 6b | `ChatService.GetChatMembers` (идемпотентна, чтение) | 100 мс (по аналогии с 16); 2 попытки x 40 мс, пауза 10 мс | VirtualService `chat-service`, маршрут `chat-6a-6b` | `100ms` | `attempts: 1`, `perTryTimeout: 40ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 10ms` |
| 7 | `ModerationService.DeleteMessage` (идемпотентна, UPDATE) | 300 мс; 2 попытки x 120 мс, пауза 10 мс (250 мс) | VirtualService `moderation-service`, маршрут `delete-message-7` | `300ms` | `attempts: 1`, `perTryTimeout: 120ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 10ms` |
| 16 | `ChatService.GetChatMembers` (идемпотентна, чтение) | 100 мс; 2 попытки x 40 мс, пауза 10 мс (90 мс) | VirtualService `chat-service`, маршрут `get-chat-members-16` (match по sourceLabels `app: delivery-worker`) | `100ms` | `attempts: 1`, `perTryTimeout: 40ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream`, `backoff: 10ms` |
| 17 | `GatewayService.DeliverMessage` (идемпотентна по message_id+recipient_id; NOT_FOUND - офлайн, не повторять) | 200 мс; 2 попытки x 80 мс, пауза 20 мс (180 мс) | VirtualService `gateway-from-dw`, маршрут `deliver-message-17` | `200ms` | `attempts: 1`, `perTryTimeout: 80ms`, `retryOn: unavailable,deadline-exceeded,reset,connect-failure,refused-stream` (без not-found), `backoff: 20ms` |

Связь 1 (Client -> Gateway): настроена в `VirtualService ingress-to-gateway`, таймауты по путям, `retries.attempts: 0` (повторяет клиент, дублирования нет). Связи вне mesh: 2 (OIDC) и 21 (Push) - таймауты и повторы заданы в приложении (Gateway/NS) по BUDGET ДЗ2; БД/Redis/Kafka и асинхронные связи - вне Istio, повторы в продюсерах/консьюмерах и DLQ.

*В колонке retries значение `backoff` - это пауза из BUDGET. В `VirtualService` поле `backoff` отсутствует; фактически действует базовый интервал Envoy 25 мс (при необходимости настраивается через EnvoyFilter).*

### 1.2. POOL (сервис `message-service`)

| Поле | Значение | Влияние на запросы при нагрузке или отказе |
| :--- | :--- | :--- |
| `trafficPolicy.loadBalancer.simple` | `LEAST_REQUEST` | При нагрузке запросы идут на под с наименьшим числом активных запросов, что снижает tail latency и не допускает накопления очереди на медленном поде. |
| `trafficPolicy.connectionPool.http.http2MaxRequests` | `1000` | Ограничивает число одновременных HTTP/2 (gRPC) запросов к каждому поду. При пиковой нагрузке или деградации пода избыточные запросы не переполняют пул соединений; Istio применяет overflow и распределяет нагрузку на другие поды. |
| `trafficPolicy.outlierDetection.consecutive5xxErrors` | `5` (при `interval: 10s`, `baseEjectionTime: 30s`, `maxEjectionPercent: 50`) | При отказе экземпляра (5 ошибок 5xx подряд, включая gRPC unavailable) под временно исключается из балансировки на 30s; запросы уходят на здоровые поды. Через 30s под возвращается в пул. |

## 2. Доставка через Argo CD

Манифесты находятся в `deploy/argocd/`:
- `projects.yaml` - три `AppProject`: `messenger-apps` (приложения и Istio-ресурсы в namespace `messenger`), `messenger-monitoring` (ServiceMonitor, PodMonitor, PrometheusRule в `monitoring`), `messenger-telemetry` (Telemetry в `istio-system`);
- `applications.yaml` - `Application` для dev и prod приложений, мониторинга и Telemetry.

**Стратегия синхронизации.** В обоих окружениях включены `automated` sync и `selfHeal: true`. Различие в `prune`: в dev `prune: true` (удаление лишних ресурсов при рефакторинге), в prod `prune: false` (защита от случайного удаления). Ревизия одинаковая (`DZ4`), кластеры условные: dev - in-cluster, prod - `https://prod.k8s.example.com`.

**Взаимодействие с HPA.** В `Application` добавлены `ignoreDifferences` для `apps/Deployment` по `/spec/replicas` и `syncOptions: RespectIgnoreDifferences=true`. Argo CD не перезаписывает число реплик, которым управляет HPA, но продолжает исправлять другие дрейфы через `selfHeal`.

**Доставка мониторинга.** Отдельный `AppProject messenger-monitoring` и `Application monitoring-dev/prod` с `directory.recurse: true` по пути `monitoring`. Правила оформлены как `PrometheusRule` (CRD), а не как обычный файл с `groups:`; поэтому обычный файл правил не применяется как манифест Kubernetes.

**Наименьшие привилегии.** `AppProject` ограничивает `sourceRepos`, `destinations` (кластеры и namespace) и whitelist видов ресурсов. Проект `messenger-telemetry` разрешает только namespace `istio-system` и вид `telemetry.istio.io/Telemetry`, что требуется для доставки Telemetry шлюза.

## 3. Сбор метрик

### 3.1. SCRAPE

| Источник | Вид и имя ресурса сбора | Селектор | Порт | Путь | interval |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Входной шлюз Istio (`istio-ingressgateway`) - метрики шлюза | PodMonitor `istio-ingressgateway` (namespace `monitoring`) | `istio: ingressgateway` (namespace `istio-system`) | 15090 | `/stats/prometheus` | 15s |
| Приложения (`gateway`, `message-service`, `presence-service`, `history-service`, `delivery-worker`, `notification-service`, `chat-service`, `moderation-service`) - метрики приложений | ServiceMonitor `messenger-apps` (namespace `monitoring`) | `app in (gateway, message-service, presence-service, history-service, delivery-worker, notification-service, chat-service, moderation-service)` (namespace `messenger`) | `http-metrics` (9099) | `/metrics` | 15s |
| Прокси Istio (sidecar `istio-proxy`) в подах приложений - метрики прокси Istio | PodMonitor `istio-proxy` (namespace `monitoring`) | `app in (gateway, message-service, presence-service, history-service, delivery-worker, notification-service, chat-service, moderation-service)` (namespace `messenger`) | 15090 | `/stats/prometheus` | 15s |

### 3.2. Обоснование интервала

Самое короткое окно `rate` в правилах - 5 минут (короткое окно burn-rate алерта). При интервале 15s в окно 5m попадает `5m / 15s = 20` измерений, что больше требуемых 4. Интервал 15s выбран как компромисс между точностью и нагрузкой на Prometheus; в dev и prod используется одинаковый интервал.

### 3.3. Как Prometheus находит источники

Prometheus Operator (kube-prometheus-stack) выбирает ServiceMonitor и PodMonitor по метке `release: kube-prometheus-stack` (значения `serviceMonitorSelectorNilUsesHelmValues: true` и `podMonitorSelectorNilUsesHelmValues: true`). Все ресурсы сбора имеют эту метку и лежат в namespace `monitoring`. Внутри ресурсов `namespaceSelector.matchNames` указывает, где искать Service или Pod: `messenger` для приложений и sidecar, `istio-system` для шлюза. Далее Prometheus скрейпит выбранные объекты по указанному порту и пути.

### 3.4. Доступ при строгом mTLS и отсутствие двойного сбора

В `PeerAuthentication` включён `STRICT`, но порты метрик исключены через `portLevelMtls: DISABLE`: 9099 (метрики приложений) и 15090 (метрики sidecar и шлюза). Prometheus подключается к ним по HTTP без mTLS; остальной трафик защищён строгим mTLS.

Двойной сбор исключён: ServiceMonitor `messenger-apps` собирает порт 9099, PodMonitor `istio-proxy` - порт 15090, PodMonitor `istio-ingressgateway` - порт 15090. Это разные объекты и разные наборы рядов. Метрики очередей, хранилищ и экспортёров в задание не входят и не собираются.

## 4. Показатели доступности и задержки (SLI)

Выбран сценарий S1 (личное сообщение) и два SLO из таблицы SLO ДЗ2: доступность 99.9% и задержка p99 < 300 мс за 30 суток.

**Замена метрик.** В METRICS ДЗ2 для Gateway были указаны `envoy_http_downstream_rq_xx` и `envoy_http_downstream_rq_time`. По условию ДЗ4 используются метрики входного шлюза Istio: `istio_requests_total` и `istio_request_duration_milliseconds_bucket`. Замена зафиксирована здесь.

**Выделение трафика S1.** Используются метки `destination_service_name="gateway"`, `destination_service_namespace="messenger"`, `url_path=~"/chats/[^/]+/messages"`, `request_method="POST"`. Метки `url_path` и `request_method` добавляются через Telemetry `deploy/telemetry-gateway/telemetry.yaml` (tagOverrides для REQUEST_COUNT и REQUEST_DURATION). Если метки отсутствуют, допускается считать SLI по всему трафику Gateway; в нашем случае метки настроены.

**Бакет задержки.** В стандартных бакетах Istio нет границы 300 мс. Ближайший меньший бакет - 250 мс. Он выбран; SLI получается более строгим (доля запросов <= 250 мс вместо <= 300 мс). В таблице SLI в колонке «Бакет» указано 250.

### 4.1. SLI

| НФТ из ДЗ#1 | SLO и окно | Бюджет ошибок | Ряд и файл правил | Бакет | Алерт | Окна и порог алерта | severity |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Доступность 99.9% | >= 99.9% успешных запросов S1 за скользящие 30 суток | 0.1% (8.07 млн ошибок в месяц при среднем 3115 RPS) | `sli:s1_availability:ratio_30d` в `monitoring/rules/sli-recording.yaml` | - | `S1AvailabilityBurnRateHigh` | long 1h, short 5m, threshold 14.4 (скорость расходования в 14.4 раза выше допустимой) | page |
| Latency S1 p99 < 300 мс | 99% запросов S1 <= 300 мс за скользящие 30 суток | 1% (12 млн медленных запросов в месяц при среднем 463 RPS) | `sli:s1_latency_good:ratio_30d` в `monitoring/rules/sli-recording.yaml` | 250 (ближайший меньший к 300) | `S1LatencyBurnRateHigh` | long 1h, short 5m, threshold 14.4 | page |

### 4.2. Срок хранения

В prod `retention: 31d` (покрывает 30-суточное окно SLO с запасом), в dev `retention: 7d`. Диск Prometheus в prod - 100Gi. Расчёт: при интервале 15s за 30 суток одна серия даёт 172 800 точек; при ~30-50 тыс. активных серий это ~5-9 млрд точек, с учётом сжатия и индексов ~10-25 ГБ, что укладывается в 100Gi с запасом.

## 5. Оповещения о расходовании бюджета ошибок

Правила находятся в `monitoring/rules/burn-rate-alerts.yaml`. Для каждого SLO настроен один burn-rate алерт с двумя окнами (long 1h, short 5m) и общим порогом 14.4; алерт срабатывает, когда скорость расходования превышает порог одновременно в обоих окнах. Severity `page`. В аннотациях указаны сценарий (S1, личное сообщение) и показатель (доступность или задержка).

Правила оформлены как `PrometheusRule` с меткой `release: kube-prometheus-stack` в namespace `monitoring`. Prometheus Operator выбирает `PrometheusRule` по этой метке (аналогично ServiceMonitor/PodMonitor). После синхронизации Argo CD правила автоматически загружаются в Prometheus. Обычный файл с `groups:` как манифест Kubernetes не применяется; используется CRD `PrometheusRule`.

## 6. Локальная проверка

### 6.1. Инструменты и версии

- Terraform v1.5+ (или OpenTofu v1.6+)
- Helm v3.14+
- kubeconform v0.6.7+
- promtool (Prometheus 2.x)
- python3 + PyYAML (для извлечения `spec` из PrometheusRule)
- Схемы Kubernetes: 1.30.0
- Схемы CRD: `https://raw.githubusercontent.com/datreeio/CRDs-catalog/main` (шаблон `{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json`)

### 6.2. Команды из корня репозитория

Все проверки собраны в `Makefile`. Запуск:

```bash
make validate-all
```

Цели по отдельности:
```bash
make validate-tf
make validate-tf-platform
make validate-apps
make validate-argocd
make validate-monitoring
make validate-rules
make validate-telemetry
```

Если нужно запустить вручную, сначала задаём переменные:

```bash
export K8S_VERSION=1.30.0
export CRDS=https://raw.githubusercontent.com/datreeio/CRDs-catalog/main
```

1. Helm-чарты приложений (dev и prod):
```bash
helm lint deploy/messenger -f deploy/messenger/values-dev.yaml
helm lint deploy/messenger -f deploy/messenger/values-prod.yaml

helm template messenger deploy/messenger -f deploy/messenger/values-dev.yaml | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"

helm template messenger deploy/messenger -f deploy/messenger/values-prod.yaml | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
```

2. Манифесты Argo CD:
```bash
kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  deploy/argocd/projects.yaml deploy/argocd/applications.yaml
```

3. Манифесты мониторинга (сбор метрик и правила):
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

4. Манифест Telemetry для входного шлюза:
```bash
kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  deploy/telemetry-gateway/telemetry.yaml
```

5. Правила Prometheus через `promtool` (извлекаем `spec` из `PrometheusRule`):
```bash
python3 -c "import yaml,sys; print(yaml.safe_dump(yaml.safe_load(open('monitoring/rules/sli-recording.yaml'))['spec']))" | \
  promtool check rules /dev/stdin

python3 -c "import yaml,sys; print(yaml.safe_dump(yaml.safe_load(open('monitoring/rules/burn-rate-alerts.yaml'))['spec']))" | \
  promtool check rules /dev/stdin
```

6. Terraform (облачная инфраструктура и платформа):
```bash
(cd infra/terraform && terraform init -backend=false && terraform validate)
(cd infra/platform && terraform init -backend=false && terraform validate)
```

7. Чарт kube-prometheus-stack с обновлёнными values (изменён retention в `infra/platform/`):
```bash
helm template kube-prometheus-stack kube-prometheus-stack \
  --repo https://prometheus-community.github.io/helm-charts \
  --version 58.2.1 \
  --namespace monitoring \
  -f infra/platform/monitoring-values-dev.yaml \
  --include-crds \
  --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -ignore-missing-schemas

helm template kube-prometheus-stack kube-prometheus-stack \
  --repo https://prometheus-community.github.io/helm-charts \
  --version 58.2.1 \
  --namespace monitoring \
  -f infra/platform/monitoring-values-prod.yaml \
  --include-crds \
  --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -ignore-missing-schemas
```

### 6.3. Изменения в infra/platform и повтор проверок из ДЗ#3

В `infra/platform/monitoring-values-prod.yaml` добавлен `retention: 31d`, в `monitoring-values-dev.yaml` - `retention: 7d`. В связи с изменением `infra/platform/` повторены проверки из пункта 8 ДЗ#3: `terraform validate` для `infra/platform`, а также `helm template` для `kube-prometheus-stack` с новыми values и проверка через `kubeconform -strict --include-crds --kube-version 1.30.0`.

### 6.4. Ограничения проверки

Все манифесты (Helm-вывод, Argo CD, мониторинг, Telemetry) прошли строгую проверку `kubeconform` со схемами CRD из `datreeio/CRDs-catalog`. Если для какого-либо CRD схема отсутствует в каталоге, допускается использовать `-ignore-missing-schemas` и перечислить пропущенные типы; в нашем прогоне пропусков не было. `promtool check rules` прошёл для обоих файлов правил (6 и 2 правила соответственно).
