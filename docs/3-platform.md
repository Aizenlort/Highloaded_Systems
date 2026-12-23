# ДЗ#3. Платформа: Helm и инфраструктура как код

## 1. Диаграмма C4 Deployment

Исходник диаграммы развертывания для окружения `prod` находится в файле [deployment.puml](./diagrams/deployment.puml). 
На диаграмме отражены 3 зоны доступности (ru-central1-a, ru-central1-b, ru-central1-d), управляемые сервисы (PostgreSQL: мастер в A + синхронная реплика в B; Redis: мастер в A + реплика в B) и ресурсы внутри кластера Kubernetes (приложения с sidecar Istio, Cassandra и Kafka в StatefulSet по 1 поду на зону, istiod и мониторинг). Для приложений указаны максимальные реплики HPA по зонам; базовые реплики - в таблице REPLICAS. В каждой зоне по 4 узла standard-v3 (16 vCPU, 64 GiB RAM, 100 GiB boot). Балансировщик - Yandex NLB, создаётся CCM по Service типа `LoadBalancer` входного шлюза Istio; внешний адрес - статический из `yandex_vpc_address`, передаётся в `service.loadBalancerIP` (values чарта gateway).

## 2. Выбор облачных ресурсов и хранилищ (STORAGE)

| Хранилище / Очередь | Исходные данные и расчёт | Выбранная конфигурация | Сохранность и восстановление |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** | Чаты/участники: ~10 млн чатов x200 Б = 2 ГБ; участники ~100 млн x50 Б = 5 ГБ; idempotency_keys (TTL 7 суток): 45 млн/сутки x7 = 315 млн x100 Б = 31.5 ГБ; индексы ~30% = ~12 ГБ; итого ~51 ГБ с запасом до 80 ГБ. | **Managed** Yandex MDB PostgreSQL, s2.medium (4 vCPU, 16 GiB), 1 мастер (AZ A) + 1 синхронная реплика (AZ B), диск 100 ГБ `network-ssd`. | RPO=0; автоматическое переключение на реплику; бэкапы раз в сутки, 7 дней. |
| **Redis** | Presence: 200 тыс. активных x100 Б = 20 МБ; history cache: 10 млн открытий/сутки x TTL 5 мин -> ~35 тыс. ключей x50 КБ = 1.7 ГБ; dedup: 90 млн ключей x50 Б = 4.5 ГБ; итого ~6.2 ГБ. | **Managed** Yandex MDB Redis, s2.medium (4 vCPU, 16 GiB RAM), мастер (AZ A) + реплика (AZ B), диск 50 ГБ. | Данные эфемерны; при потере кэш восстанавливается из Cassandra, presence - по heartbeat. |
| **Cassandra** | 45 млн x1 КБ = 45 ГБ/сутки. Срок хранения - **1 год** (как в расчёте ДЗ#1/ДЗ#2: ~64 ТБ/год с RF=3 и overhead). 45x365=16 425 ГБ; x3 RF=49 275 ГБ; x1.3 compaction=64 058 ГБ; /3 узла ~ 21 353 ГБ/узел. | **Self-hosted** StatefulSet, 3 узла (по 1 в AZ), по **22 ТБ** NVMe SSD (итого 66 ТБ), requests 2 CPU/8 GiB. | RF=3, LOCAL_QUORUM; потеря 1 зоны допустима; снапшоты в Object Storage раз в сутки. |
| **Kafka** | Retention 7 суток (операционные события, не история): message-events ~595 ГБ, presence-events ~121 ГБ, push-requests ~2 594 ГБ; с RF=3: 1 785+363+7 782=9 930 ГБ; /3 брокера ~ 3 310 ГБ/брокер. | **Self-hosted** StatefulSet, 3 брокера (по 1 в AZ), по **4 ТБ** NVMe SSD (12 ТБ), requests 1 CPU/4 GiB. | RF=3, min.insync.replicas=2; потеря 1 брокера/зоны допустима. |
| **Prometheus** | Метрики кластера, интервал 15s; при 30 сутках и ~30-50 тыс. активных серий нужно ~10-25 ГБ. | **Self-hosted** (kube-prometheus-stack). PVC 100 ГБ, `storageClassName: yc-network-ssd`, `retention: 30d` в prod (`7d` в dev). | Данные мониторинга не критичны; retention 30d в prod. |

Подключение приложений:
- PostgreSQL и Redis - managed Yandex MDB; приложения подключаются по внутренним FQDN (`<cluster-id>.mdb.yandexcloud.net:6432` для PG, `:6379` для Redis), пароли/сертификаты - в Kubernetes Secret, TLS обязателен. Security group `mdb_sg` разрешает трафик из подсетей кластера (10.0.0.0/8) на 6432/6379.
- Cassandra и Kafka - self-hosted в K8s, доступ по DNS Service (`cassandra.messenger.svc.cluster.local:9042`, `kafka.messenger.svc.cluster.local:9092`). Пароли/ACL - в Secret. Сеть - внутри кластера, mTLS не требуется (строгий mTLS Istio - для приложений; к Cassandra/Kafka идёт прямой трафик через Service).

## 3. Ресурсы приложений и реплики (REPLICAS)

Методика:
- Нагрузка разбита на группы операций с разной CPU-стоимостью. CPU-стоимость - инженерная оценка по типовым бенчмаркам Go HTTP/gRPC/WS на 1 vCPU (открытые бенчмарки Go `net/http`, `gRPC-go`, `gorilla/websocket`; условия: 1 vCPU 2 ГГц, TLS терминируется на gateway, запас ~30% на сериализацию и GC).
- `demand_cpu = Σ (RPS_группы x CPU_на_операцию)`.
- `peak_replicas = ceil(demand_cpu_peak / (request_cpu x target_utilization))`.
- `max HPA = ceil(peak_replicas x 3/2)` - запас на отказ одной зоны: поды распределены по 3 зонам равномерно, при отказе остаётся 2/3, поэтому max должен покрывать пик после потери зоны.
- Средняя нагрузка ~ пик / 5 (коэффициент пика из ДЗ#1). `avg_replicas = ceil((demand_cpu_peak / 5) / (request_cpu x target_utilization))`.
- `min HPA = ceil(avg_replicas x 3/2)` - чтобы после отказа зоны оставшиеся поды покрывали среднюю нагрузку.
- Цель по CPU: 70% для latency-чувствительных (Gateway, Presence, History, Delivery Worker), 75% для Message Service, 80% для Notification Service (I/O-bound, CPU не узкое место).
- Шаблон HPA использует `type: Resource` (CPU utilization от requests контейнера приложения). Когда HPA включён, шаблон Deployment не задаёт `replicas` - числом реплик управляет HPA.

| Сервис | Группы операций и пиковый RPS | CPU на операцию (оценка) | demand_cpu (пик) | Requests / Limits | target | Реплики в пик | HPA min / max |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Gateway** | HTTP history 580; HTTP light (create/mod) 75; WS inbound (send, receipt, presence, group send) 14 920; WS outbound (broadcast 12 365 + deliver 9 857) 22 222 | history 3 мс; light 0.5 мс; WS in 0.4 мс; WS out 0.2 мс | 580x3 + 75x0.5 + 14920x0.4 + 22222x0.2 = 1.74+0.04+5.97+4.44 = **12.19 CPU** | 1 CPU, 1 GiB / 2 CPU, 2 GiB | 70% | ceil(12.19 / 0.7) = **18** | min 6, max **27** |
| **Message Service** | SendMessage 2605; DeliveryReceipt 2315 | 2 мс (средневзвешенно: запись PG + Cassandra + Kafka) | 4920x2 мс = **9.84 CPU** | 1 CPU, 1 GiB / 2 CPU, 2 GiB | 75% | ceil(9.84 / 0.75) = **14** | min 5, max **21** (+1 канареечный под = 22) |
| **Presence Service** | Heartbeat/Typing 10 000 | 0.1 мс (SETEX в Redis) | 10000x0.1 мс = **1.0 CPU** | 0.2 CPU, 256 MiB / 0.5 CPU, 512 MiB | 70% | ceil(1.0 / 0.14) = **8** | min 3, max **12** |
| **History Service** | GetHistory 580 | 3.5 мс (кэш/чтение Cassandra + JSON 50 КБ) | 580x3.5 мс = **2.03 CPU** | 0.5 CPU, 512 MiB / 1 CPU, 1 GiB | 70% | ceil(2.03 / 0.35) = **6** | min 3, max **9** |
| **Delivery Worker** | consume message-events 521; CS GetMembers 290; Redis presence 1042; GW DeliverMessage 9857; Kafka PushRequested 21457 | consume 2 мс; CS 0.5 мс; Redis 0.2 мс; GW 0.5 мс; Kafka 0.2 мс | 521x2 + 290x0.5 + 1042x0.2 + 9857x0.5 + 21457x0.2 = 1.04+0.145+0.208+4.93+4.29 = **10.61 CPU** | 1 CPU, 1 GiB / 2 CPU, 2 GiB | 70% | ceil(10.61 / 0.7) = **16** | min 6, max **24** |
| **Notification Service** | PushRequested 21 457 | 0.067 мс (I/O-bound, HTTP в APNs/FCM; 3000 msg/s на 0.2 CPU request при 100%) | 21457x0.067 мс = **1.44 CPU** | 0.2 CPU, 256 MiB / 0.5 CPU, 512 MiB | 80% | ceil(1.44 / 0.16) = **9** | min 3, max **14** |
| **Chat Service** | GetChatMembers 290; CreateChat 25 | 1 мс (PG query) | 315x1 мс = **0.315 CPU** | 0.2 CPU, 256 MiB / 0.5 CPU, 512 MiB | - (без HPA) | ceil(0.315 / 0.14) = **3** | фиксировано **3** |
| **Moderation Service** | DeleteMessage 50 | 1 мс (Cassandra SELECT + UPDATE) | 50x1 мс = **0.05 CPU** | 0.2 CPU, 256 MiB / 0.5 CPU, 512 MiB | - (без HPA) | 1 по нагрузке; для HA фиксировано **2** | фиксировано **2** |

Обоснование HPA:
- **Метрика:** `Resource` CPU (utilization от requests контейнера). Для всех сервисов нагрузка коррелирует с CPU; лаг Kafka для DW/NS не используется, чтобы не вводить дополнительный адаптер (KEDA/prometheus-adapter).
- **Цели:** 70% для Gateway, Presence, History, Delivery Worker (latency-чувствительные, нужен запас на всплески); 75% для Message Service (пики короткие, запись в БД); 80% для Notification Service (I/O-bound, высокая утилизация CPU безопасна).
- **Минимум:** выведен из средней нагрузки и отказа зоны. Например, Gateway: средний RPS ~ 7559.5 (пик/5), avg demand ~ 2.44 CPU, avg_replicas ~ 4, `min = ceil(4 x 3/2) = 6`. При отказе зоны остаётся 4 пода - покрывают среднюю нагрузку.
- **Максимум:** выведен из пиковой нагрузки и отказа зоны: `max = ceil(peak_replicas x 3/2)`. Gateway: peak 18 -> max 27; при отказе зоны из 27 подов остаётся 18 - ровно покрывают пик. Аналогично для остальных сервисов.
- **Chat Service:** по расчёту нужно 3 пода (315 RPS x 1 мс / 0.14 = 2.25 -> 3); фиксируем 3 (ранее было 2). **Moderation Service:** по нагрузке достаточно 1, фиксируем 2 для HA.
- **Базовые `replicas` в `values-prod.yaml`** - стартовое значение для не-HPA сервисов (Chat=3, Moderation=2) и для документации. Для сервисов с HPA шаблон Deployment не выводит `replicas`, управление - за HPA.

## 4. Суммарные запросы в кластере (REQUESTS)

Таблица учитывает максимальное количество подов (одновременный максимум HPA), requests приложений, sidecar-прокси Istio (0.1 CPU, 128 MiB на под), а также инфраструктурные компоненты.

| Что размещается | Количество x requests | CPU | Память |
| :--- | :--- | :--- | :--- |
| **Gateway** | 27 подов x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 27 x 1.1 = **29.7 CPU** | 27 x 1152 = **31 104 MiB** |
| **Message Service (+ Canary)** | 22 пода x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 22 x 1.1 = **24.2 CPU** | 22 x 1152 = **25 344 MiB** |
| **Presence Service** | 12 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 12 x 0.3 = **3.6 CPU** | 12 x 384 = **4 608 MiB** |
| **History Service** | 9 подов x (0.5 CPU, 512 MiB + 0.1 CPU, 128 MiB) | 9 x 0.6 = **5.4 CPU** | 9 x 640 = **5 760 MiB** |
| **Delivery Worker** | 24 пода x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 24 x 1.1 = **26.4 CPU** | 24 x 1152 = **27 648 MiB** |
| **Notification Service** | 14 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 14 x 0.3 = **4.2 CPU** | 14 x 384 = **5 376 MiB** |
| **Chat + Moderation** | 5 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 5 x 0.3 = **1.5 CPU** | 5 x 384 = **1 920 MiB** |
| **Cassandra** | 3 узла x (2 CPU, 8 GiB) | **6.0 CPU** | **24 576 MiB** |
| **Kafka** | 3 брокера x (1 CPU, 4 GiB) | **3.0 CPU** | **12 288 MiB** |
| **Istio (Ingress + Control Plane)** | Резерв платформы | **2.0 CPU** | **2 048 MiB** |
| **Мониторинг** | Резерв платформы | **2.0 CPU** | **8 192 MiB** |
| **ИТОГО** | | **108.0 CPU** | **~148 864 MiB (~145 GiB)** |

## 5. Размеры узлов и размещение (NODES)

Узлы `standard-v3` (16 vCPU, 64 GiB RAM, 100 ГБ SSD boot). Доступно подам на узле: 15 CPU, 60 GiB. 3 зоны x 4 узла = 12 узлов, суммарно 180 CPU, 720 GiB.

**Размещение подов по узлам (штатный режим, max HPA).** Поды распределяются `topologySpreadConstraints` по зонам и `podAntiAffinity` по узлам. Один из вариантов:
- В каждой зоне 4 узла. На каждом узле: Gateway 2 (2.2 CPU), Message 2 (2.2), Presence 1 (0.3), History 1 (0.6), Delivery 2 (2.2), Notification 1 (0.3), Chat/Moderation 1 (0.3) = ~8.1 CPU и ~8.5 GiB. Оставшийся запас ~6.9 CPU / 51.5 GiB.
- Cassandra и Kafka - StatefulSet по 1 поду на зону; размещаются на отдельных узлах (nodeSelector/anti-affinity). В зоне: один узел с Cassandra (2 CPU, 8 GiB) и один с Kafka (1 CPU, 4 GiB); на этих узлах меньше приложений.
- На узле с Cassandra: приложения ~6 CPU + Cassandra 2 CPU = ~8 CPU, память ~4 GiB + 8 GiB = 12 GiB.
- На узле с Kafka: приложения ~6 CPU + Kafka 1 CPU = ~7 CPU, память ~4+4=8 GiB.
- Остальные два узла в зоне несут приложения: ~8-9 CPU каждый.

**После отказа одной зоны:** поды приложений из упавшей зоны пересоздаются на 8 оставшихся узлах. Cassandra и Kafka из упавшей зоны **не переезжают** (PVC зональные); их 1/3 временно недоступна, но RF=3 позволяет работать на 2 репликах. Расчёт:
- Приложения (все 99 CPU без Cassandra/Kafka) + оставшиеся Cassandra (2 узла x2=4 CPU) + Kafka (2x1=2 CPU) = 105 CPU.
- Доступно 8 узлов x15 = 120 CPU; запас 15 CPU (12.5%).
- Память: приложения ~108 GiB + Cassandra 16 GiB + Kafka 8 GiB = 132 GiB; доступно 480 GiB.

**DEV:** 1 зона, 2 узла `standard-v3` (8 vCPU, 32 GiB) - доступно 15 CPU, 60 GiB. Расчёт: Gateway, Message, Presence, History, Delivery, Notification по 1 реплике с sidecar = 4.5 CPU, ~4.8 GiB; Chat 3 реплики и Moderation 2 (базовые значения из values.yaml, в dev не переопределяются) = 1.5 CPU, ~1.9 GiB; итого приложения ~6.0 CPU, ~6.6 GiB. Резерв платформы (gateway, istiod, мониторинг) = 1.5 CPU, 2 GiB; Cassandra 1 узел (1 CPU, 4 GiB), Kafka 1 брокер (0.5 CPU, 2 GiB). Всего ~9.0 CPU, ~14.6 GiB < 15 CPU, 60 GiB.

## 6. Настройки Helm-чартов (Umbrella)

Чарты находятся в каталоге `deploy/messenger/`. Используется один umbrella-чарт с шаблонами, которые итерируются по списку сервисов. Настройки для dev и prod задаются в файлах `values-dev.yaml` и `values-prod.yaml`.

**HPA и PDB:**
В `values-prod.yaml` включены HPA для Gateway (max 27), Message (max 21), Presence (max 12), History (max 9), Delivery Worker (max 24), Notification (max 14); для Chat и Moderation HPA выключен (фиксировано 3 и 2 пода соответственно). Все HPA используют метрику `Resource` CPU (utilization от requests контейнера приложения) с целью 70-80% от request; при включённом HPA шаблон Deployment не задаёт `replicas`, числом управляет HPA.

PDB использует `maxUnavailable: 1` (а не `minAvailable`): при HPA `minReplicas=3` и размещении подов по 3 зонам любой `minAvailable >= minReplicas` заблокирует вывод узла (drain) - нельзя будет убрать ни один под. `maxUnavailable: 1` допускает вывод одного пода на узел, оставляя 2 из 3 работающими; сервис продолжает отвечать. При HPA max (24-25) `maxUnavailable: 1` также безопасен.

**Корректное завершение с Istio (native sidecar):**
- В Istio 1.22 включены native sidecars (`ENABLE_NATIVE_SIDECARS=true` на istiod, аннотация `sidecar.istio.io/nativeSidecar: "true"` на поде). `istio-proxy` инжектируется как init-контейнер с `restartPolicy: Always` (Kubernetes 1.29+).
- Порядок запуска: init-контейнер `istio-proxy` стартует и становится готов первым, затем стартует контейнер приложения. Поэтому `holdApplicationUntilProxyStarts` больше не нужен.
- Порядок завершения: при удалении пода K8s посылает SIGTERM контейнерам приложения; они выполняют `preStop` (`sleep 5`), readiness становится false, трафик перестаёт поступать, приложение завершает in-flight запросы и выходит. Только после этого K8s посылает SIGTERM native sidecar-контейнеру `istio-proxy`; прокси дренирует оставшиеся соединения (по умолчанию `EXIT_ON_ZERO_ACTIVE_CONNECTIONS=true`) и завершается. Таким образом прокси живёт дольше приложения.
- `terminationGracePeriodSeconds: 60` покрывает `preStop` (5 с) + время завершения приложения + дренаж прокси.

## 7. Инструкции по проверке

### Инструменты и версии
- Terraform: v1.10+ (backend `use_lockfile` требует 1.10+); или OpenTofu v1.6+
- Helm: v3.18+
- kubeconform: v0.6.7+
- Kubernetes: v1.30.0

### 1. Проверка Helm-чартов приложений (из корня репозитория)

```bash
export K8S_VERSION=1.30.0
export CRDS=https://raw.githubusercontent.com/datreeio/CRDs-catalog/main

helm lint deploy/messenger -f deploy/messenger/values-dev.yaml
helm lint deploy/messenger -f deploy/messenger/values-prod.yaml

helm template messenger deploy/messenger -f deploy/messenger/values-dev.yaml --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"

helm template messenger deploy/messenger -f deploy/messenger/values-prod.yaml --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
```

### 1a. Проверка манифестов Cassandra и Kafka (StatefulSet)

```bash
kubeconform -strict -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  deploy/cassandra/statefulset.yaml deploy/cassandra/service.yaml \
  deploy/cassandra/statefulset-dev.yaml \
  deploy/kafka/statefulset.yaml deploy/kafka/service.yaml \
  deploy/kafka/statefulset-dev.yaml
```

### 2. Проверка облачной инфраструктуры
```bash
cd infra/terraform
terraform init -backend=false
terraform validate
cd ../..
```

### 3. Проверка платформы (Istio, Prometheus)
```bash
cd infra/platform
terraform init -backend=false
terraform validate
cd ../..
```

### 4. Проверка Helm-релизов Istio и kube-prometheus-stack (симуляция terraform apply)

```bash
export CRDS=https://raw.githubusercontent.com/datreeio/CRDs-catalog/main
export K8S_VERSION=1.30.0
export ISTIO_VERSION=1.22.0

# Один раз скачать релиз Istio с GitHub (чарты внутри tarball)
mkdir -p .cache
curl -fsSL "https://github.com/istio/istio/releases/download/${ISTIO_VERSION}/istio-${ISTIO_VERSION}-linux-amd64.tar.gz" -o .cache/istio.tar.gz
tar -xzf .cache/istio.tar.gz -C .cache
rm -f .cache/istio.tar.gz

# Istio (все три чарта из локального релиза)
# istiod в релизе лежит по пути manifests/charts/istio-control/istio-discovery
# (не manifests/charts/istiod).
helm template istio-base ".cache/istio-${ISTIO_VERSION}/manifests/charts/base" --namespace istio-system --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas
helm template istiod ".cache/istio-${ISTIO_VERSION}/manifests/charts/istio-control/istio-discovery" --namespace istio-system --kube-version "$K8S_VERSION" | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas
helm template istio-ingress-dev ".cache/istio-${ISTIO_VERSION}/manifests/charts/gateway" --namespace istio-system --kube-version "$K8S_VERSION" --skip-schema-validation --set service.type=LoadBalancer --set service.loadBalancerIP=198.51.100.10 | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas
helm template istio-ingress-prod ".cache/istio-${ISTIO_VERSION}/manifests/charts/gateway" --namespace istio-system --kube-version "$K8S_VERSION" --skip-schema-validation --set service.type=LoadBalancer --set service.loadBalancerIP=198.51.100.20 | \
  kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas

# kube-prometheus-stack для dev и prod (--include-crds, чтобы CRD Prometheus Operator тоже проверялись)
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

Проверки Helm-шаблонов Istio выполняются из локального релиза на GitHub (`istio-1.22.0-linux-amd64.tar.gz`), потому что в текущей среде GCS-репозиторий `https://istio-release.storage.googleapis.com/charts` возвращает 403 Forbidden (Google Cloud Storage ограничен в ряде сетей, в частности из РФ). В релизе лежат те же чарты `manifests/charts/base`, `istio-control/istio-discovery` и `gateway`, что и в GCS-репо; версия фиксируется номером релиза. В `infra/platform/istio.tf` релизы `helm_release` по-прежнему ссылаются на официальный GCS-репозиторий (в обычной сети он доступен); версии чартов и параметры `--set service.type=LoadBalancer`, `--set service.loadBalancerIP=...` совпадают с проверяемыми.

*Примечание:* для gateway используется `--skip-schema-validation`, так как в Istio 1.22.0 схема values чарта gateway некорректно валидирует ключи `service`/`defaults` (известная проблема Istio; см. issue #57354). Схема не влияет на сами манифесты - отключается только проверка values. Флаг доступен в Helm 3.18+. Для `kube-prometheus-stack` используется `-ignore-missing-schemas`, так как часть CRD Prometheus Operator может отсутствовать в `datreeio/CRDs-catalog`.

### 5. Makefile

Все проверки собраны в `Makefile`. Запуск одной командой:

```bash
make validate-all
```

Цели по отдельности:
```bash
make validate-tf
make validate-tf-platform
make validate-apps
make validate-stateful
make validate-istio
make validate-monitoring
```

`make validate-all` включает все перечисленные выше проверки, в том числе Istio (base, istiod, gateway), kube-prometheus-stack для dev и prod (с `--include-crds --kube-version 1.30.0`) и манифесты Cassandra/Kafka.
