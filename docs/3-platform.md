# ДЗ#3. Платформа: Helm и инфраструктура как код

## 1. Диаграмма C4 Deployment

Исходник диаграммы развертывания для окружения `prod` находится в файле [deployment.puml](./diagrams/deployment.puml). 
На диаграмме отражены 3 зоны доступности (ru-central1-a, ru-central1-b, ru-central1-d), управляемые сервисы (PostgreSQL: мастер в A + синхронная реплика в B; Redis: мастер в A + реплика в B) и ресурсы внутри кластера Kubernetes (приложения с sidecar Istio, Cassandra и Kafka в StatefulSet по 1 поду на зону, istiod и мониторинг). Для приложений указаны максимальные реплики HPA по зонам; базовые реплики - в таблице REPLICAS. В каждой зоне по 4 узла standard-v3 (16 vCPU, 64 GiB RAM, 100 GiB boot). Балансировщик - Yandex NLB, создаётся CCM по Service типа `LoadBalancer` входного шлюза Istio; внешний адрес - статический из `yandex_vpc_address`, привязан к Service аннотацией.

## 2. Выбор облачных ресурсов и хранилищ (STORAGE)

| Хранилище / Очередь | Исходные данные и расчёт | Выбранная конфигурация | Сохранность и восстановление |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** | Метаданные чатов, участники, ключи идемпотентности. Объём за 30 суток ~ 80 ГБ + индексы. | **Managed** (Yandex MDB PostgreSQL, s2.medium: 4 vCPU, 16 GiB RAM). 1 мастер + 1 синхронная реплика в разных AZ. Диск 100 ГБ SSD. | RPO=0. При отказе зоны переключение на реплику автоматически. Бэкапы раз в сутки, срок хранения 7 дней. |
| **Redis** | Presence, кэш истории, дедупликация (восстановимые данные). Рабочий объём ~7 ГБ. | **Managed** (Yandex MDB Redis, s2.medium: 4 vCPU, 16 GiB RAM). Кластер с репликацией, 50 ГБ RAM. | Данные эфемерны. При потере сервисы переживут холодный старт: кэш заполнится из Cassandra, presence восстановится по heartbeat. |
| **Cassandra** | Логический объём: 45 млн x 1 КБ = 45 ГБ/сутки. Retention 30 суток: 45 x 30 = 1 350 ГБ. С RF=3: 1 350 x 3 = 4 050 ГБ. С compaction overhead ~30%: 5 265 ГБ. На 3 узла: ~1 755 ГБ/узел. | **Self-hosted** в K8s (StatefulSet `deploy/cassandra/`). 3 узла (по 1 в AZ), по **2 ТБ NVMe SSD** (итого 6 ТБ). Requests: 2 CPU, 8 GiB RAM на узел. | RF=3, LOCAL_QUORUM. Выдерживает потерю 1 зоны. Compaction: TimeWindowCompactionStrategy. Снапшоты - в бэкапы Yandex Object Storage раз в сутки. |
| **Kafka** | Объём за retention 7 суток с RF=3: message-events 595 ГБx3=1 785 ГБ, presence-events 121 ГБx3=363 ГБ, push-requests 2 594 ГБx3=7 782 ГБ. Итого ~9 930 ГБ. На 3 брокера ~3 310 ГБ/брокер. | **Self-hosted** в K8s (StatefulSet `deploy/kafka/`). 3 брокера (по 1 в AZ), по **4 ТБ NVMe SSD** (итого 12 ТБ). Requests: 1 CPU, 4 GiB RAM, limits 2 CPU, 8 GiB. Retention 7d. | RF=3, min.insync.replicas=2. Выдерживает потерю 1 брокера/зоны. Для push-requests можно сократить retention до 3d (снижает объём с ~10 до ~3.3 ТБ) - опционально, в текущей конфигурации оставлено 7d с запасом. |
| **Prometheus** | Метрики кластера. 100 ГБ хватит на 30 суток при интервале 15s. | **Self-hosted** в K8s (kube-prometheus-stack). PVC 100 ГБ SSD. | Данные мониторинга не критичны; retention 30d. |

| Сервис | Нагрузка в пик | Requests и limits | Производительность реплики и источник | Реплики в пик и настройки HPA |
| :--- | :--- | :--- | :--- | :--- |
| **Gateway** | 37 797 RPS (связь 1: 15 575 вход + связь 20: 12 365 broadcast + связь 17: 9 857 DW->GW) | Req: 1 CPU, 1 GiB<br>Lim: 2 CPU, 2 GiB | Оценка: Go/Envoy HTTP+WS, 3000 RPS при 100% CPU (типовой бенчмарк Go HTTP-прокси на 1 vCPU); при target 70% полезных 2100 RPS/под | 37 797 / 2100 = 18 подов в пик. HPA: ContainerResource CPU, target 70%, min 3, max 24 (запас 33%). База в values-prod: 7. |
| **Message Service** | 4 920 RPS (связь 3: 2605 SendMessage + 2315 DeliveryReceipt) | Req: 1 CPU, 1 GiB<br>Lim: 2 CPU, 2 GiB | Оценка: запись в Cassandra + PG + Kafka, 500 RPS при 100% CPU (доминирует синхронный CQL-запрос LOCAL_QUORUM ~3-5 мс); при target 75% полезных 375 RPS/под | 4 920 / 375 = 13 подов в пик. HPA: target 75%, min 3, max 15 (запас 15% + 1 канареечный под). База: 6. |
| **Presence Service** | 10 000 RPS (связь 5) | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | Оценка: лёгкий SETEX в Redis (sub-ms), 2000 RPS при 100% CPU; при target 70% полезных 1400 RPS/под | 10 000 / 1400 = 8 подов в пик. HPA: target 70%, min 3, max 10 (запас 25%). База: 5. |
| **History Service** | 580 RPS (связь 4) | Req: 0.5 CPU, 512 MiB<br>Lim: 1 CPU, 1 GiB | Оценка: ответ 50 КБ, JSON-сериализация + чтение Cassandra при miss, 150 RPS при 100% CPU; при target 70% полезных 105 RPS/под | 580 / 105 = 6 подов в пик. HPA: target 70%, min 3, max 8 (запас 33%). База: 4. |
| **Delivery Worker** | 39 419 ops/s (связь 15: 2605 + 16: 290 + 17: 9857 + 18: 21457 + 24a: 2605 + 24b: 2605) | Req: 1 CPU, 1 GiB<br>Lim: 2 CPU, 2 GiB | Оценка: fan-out, вызовы CS/Redis/Gateway/Kafka, 3000 ops/s при 100% CPU; при target 70% полезных 2100 ops/s/под | 39 419 / 2100 = 19 подов в пик. HPA: target 70%, min 3, max 25 (запас 32%). База: 6. |
| **Notification Service** | 21 457 msg/s (связь 19/21) | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | Оценка: I/O-bound (HTTP в APNs/FCM), 3000 msg/s при 100% CPU; при target 80% полезных 2400 msg/s/под | 21 457 / 2400 = 9 подов в пик. HPA: target 80%, min 3, max 15 (запас 67%). База: 8. |
| **Chat Service** | 315 RPS (связь 16: 290 + связь 6: 25) | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | Оценка: низкая нагрузка, работа с PG, 200 RPS при 100% CPU; 315 / 140 = 2.25 -> при фиксированной репликации 2 пода покрывают с запасом за счёт низкого target | **Фиксировано 2 пода** (по одному на зону в 3 зонах для отказоустойчивости; HPA выключен). |
| **Moderation Service** | 50 RPS (связь 7) | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | Редкие ручные запросы, 200 RPS при 100% CPU | **Фиксировано 2 пода**. HPA выключен. |

## 4. Суммарные запросы в кластере (REQUESTS)

Таблица учитывает максимальное количество подов (одновременный максимум HPA), requests приложений, sidecar-прокси Istio (0.1 CPU, 128 MiB на под), а также инфраструктурные компоненты.

| Что размещается | Количество x requests | CPU | Память |
| :--- | :--- | :--- | :--- |
| **Gateway** | 24 пода x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 24 x 1.1 = **26.4 CPU** | 24 x 1152 = **27 648 MiB** |
| **Message Service (+ Canary)** | 16 подов x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 16 x 1.1 = **17.6 CPU** | 16 x 1152 = **18 432 MiB** |
| **Presence Service** | 10 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 10 x 0.3 = **3.0 CPU** | 10 x 384 = **3 840 MiB** |
| **History Service** | 8 подов x (0.5 CPU, 512 MiB + 0.1 CPU, 128 MiB) | 8 x 0.6 = **4.8 CPU** | 8 x 640 = **5 120 MiB** |
| **Delivery Worker** | 25 подов x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 25 x 1.1 = **27.5 CPU** | 25 x 1152 = **28 800 MiB** |
| **Notification Service** | 15 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 15 x 0.3 = **4.5 CPU** | 15 x 384 = **5 760 MiB** |
| **Chat + Moderation** | 4 пода x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 4 x 0.3 = **1.2 CPU** | 4 x 384 = **1 536 MiB** |
| **Cassandra** | 3 узла x (2 CPU, 8 GiB) | **6.0 CPU** | **24 576 MiB** |
| **Kafka** | 3 брокера x (1 CPU, 4 GiB) | **3.0 CPU** | **12 288 MiB** |
| **Istio (Ingress + Control Plane)** | Резерв платформы | **2.0 CPU** | **2 048 MiB** |
| **Мониторинг** | Резерв платформы | **2.0 CPU** | **8 192 MiB** |
| **ИТОГО** | | **98.0 CPU** | **~138 240 MiB (~135 GiB)** |

## 5. Размеры узлов и размещение (NODES)

Узлы Yandex Cloud `standard-v3` (16 vCPU, 64 GiB RAM, 100 ГБ SSD boot). Доступно для подов: ~15 CPU и ~60 GiB (ОС и kubelet забирают ~6-8%).

Для отказоустойчивости (SLO требует пережить отказ одной AZ) и размещения 98 CPU берём по **4 узла в каждой из 3 зон** - всего 12 узлов. Общая ёмкость: 180 CPU, 720 GiB. При отказе 1 зоны остаётся 8 узлов: 120 CPU, 480 GiB - хватает 98 CPU и 135 GiB с запасом.

| Проверка | Нужно CPU и памяти | Доступные узлы по зонам | Размещение подов |
| :--- | :--- | :--- | :--- |
| **Штатный режим (макс. HPA)** | 98.0 CPU / 135 GiB | 3 зоны x 4 узла (по 15 CPU, 60 GiB); всего 180 CPU / 720 GiB | На каждом узле 1/3 подов из каждой зоны (topologySpreadConstraints): ~8 подов Gateway, ~5 Message, ~4 Presence, ~3 History, ~8 Delivery, ~5 Notification, ~2 Chat+Moderation, ~1 Cassandra, ~1 Kafka, ~2-3 инфраструктурных. Всего на узле ~24-30 CPU / ~50 GiB (загрузка 55% CPU, 30% RAM). |
| **После отказа 1 зоны** | 98.0 CPU / 135 GiB | 2 зоны x 4 узла (8 узлов, 120 CPU, 480 GiB) | Поды упавшей зоны пересоздаются на оставшихся 8 узлах. Загрузка ~82% CPU, 28% RAM. Запас CPU 22%. SLO доступности 99.9% сохраняется. |

Для окружения **dev** используется 1 зона, 1 узел `standard-v3` (8 vCPU, 32 GiB) - там HPA выключен, по 1 реплике, суммарно ~5 CPU.

## 6. Настройки Helm-чартов (Umbrella)

Чарты находятся в каталоге `deploy/messenger/`. Используется один umbrella-чарт с шаблонами, которые итерируются по списку сервисов. Настройки для dev и prod задаются в файлах `values-dev.yaml` и `values-prod.yaml`.

**HPA и PDB:**
В `values-prod.yaml` включены HPA для Gateway (max 24), Message (max 15), Presence (max 10), History (max 8), Delivery Worker (max 25), Notification (max 15); для Chat и Moderation HPA выключен (фиксировано 2 пода). Все HPA используют метрику `ContainerResource` CPU с целью 70-80% от request.

PDB использует `maxUnavailable: 1` (а не `minAvailable`): при HPA `minReplicas=3` и размещении подов по 3 зонам любой `minAvailable >= minReplicas` заблокирует вывод узла (drain) - нельзя будет убрать ни один под. `maxUnavailable: 1` допускает вывод одного пода на узел, оставляя 2 из 3 работающими; сервис продолжает отвечать. При HPA max (24-25) `maxUnavailable: 1` также безопасен.

**Корректное завершение с Istio:**
- `terminationGracePeriodSeconds: 30` в поде - общее время на завершение, должно превышать сумму preStop и дренажа прокси.
- `proxy.istio.io/config: '{"holdApplicationUntilProxyStarts": true, "terminationDrainDuration": "10s"}'`: приложение не стартует, пока прокси не готов принимать трафик; при завершении прокси дренирует активные соединения до 10 секунд.
- `preStop` hook на контейнере приложения: `sleep 10` - даёт время, чтобы kube-proxy и Istio убрали pod из endpoints Service до того, как приложение перестанет отвечать.
- Порядок: SIGTERM -> приложение получает preStop (sleep 10), readiness становится false -> трафик перестаёт поступать -> istio-proxy дренирует активные соединения (до 10s) -> приложение завершается -> прокси завершается -> под удаляется. Суммарно ~20 с < 30 с `terminationGracePeriodSeconds`.

## 7. Инструкции по проверке

### Инструменты и версии
- Terraform: v1.5+ (или OpenTofu v1.6+)
- Helm: v3.14+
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
  deploy/kafka/statefulset.yaml deploy/kafka/service.yaml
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

# Istio (все три чарта)
helm template istio-base base --repo https://istio-release.storage.googleapis.com/charts --version 1.22.0 --namespace istio-system --kube-version "$K8S_VERSION" | kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas
helm template istiod istiod --repo https://istio-release.storage.googleapis.com/charts --version 1.22.0 --namespace istio-system --kube-version "$K8S_VERSION" | kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas
helm template istio-ingress gateway --repo https://istio-release.storage.googleapis.com/charts --version 1.22.0 --namespace istio-system --kube-version "$K8S_VERSION" | kubeconform -strict -kubernetes-version "$K8S_VERSION" -schema-location default -schema-location "$CRDS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" -ignore-missing-schemas

# kube-prometheus-stack для dev и prod (с --include-crds, чтобы CRD Prometheus Operator тоже проверялись)
helm template kube-prometheus-stack kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts --version 58.2.1 --namespace monitoring -f infra/platform/monitoring-values-dev.yaml --include-crds --kube-version "$K8S_VERSION" | kubeconform -strict -kubernetes-version "$K8S_VERSION" -ignore-missing-schemas
helm template kube-prometheus-stack kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts --version 58.2.1 --namespace monitoring -f infra/platform/monitoring-values-prod.yaml --include-crds --kube-version "$K8S_VERSION" | kubeconform -strict -kubernetes-version "$K8S_VERSION" -ignore-missing-schemas
```

*Примечание:* для Istio-чартов и `kube-prometheus-stack` используется `-ignore-missing-schemas`, так как часть CRD (Istio CRD, Prometheus Operator CRD) может отсутствовать в `datreeio/CRDs-catalog`; при наличии схем их можно убрать. Схемы для Istio CRD в каталоге есть (группы `networking.istio.io`, `security.istio.io`, `telemetry.istio.io`), поэтому для прикладных чартов `deploy/messenger` `-ignore-missing-schemas` не используется.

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
