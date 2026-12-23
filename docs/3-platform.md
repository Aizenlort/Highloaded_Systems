# ДЗ#3. Платформа: Helm и инфраструктура как код

## 1. Диаграмма C4 Deployment

Исходник диаграммы развертывания для окружения `prod` находится в файле [deployment.puml](./diagrams/deployment.puml). 
На диаграмме отражены 3 зоны доступности (AZ) в Yandex Cloud, управляемые сервисы (PostgreSQL, Redis) и ресурсы, развернутые внутри кластера Kubernetes (приложения, Cassandra, Kafka). Балансировщик нагрузки создается контроллером Yandex Cloud на основе Service типа `LoadBalancer`, который создает Istio Ingress Gateway.

## 2. Выбор облачных ресурсов и хранилищ (STORAGE)

| Хранилище / Очередь | Исходные данные и расчёт | Выбранная конфигурация | Сохранность и восстановление |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** | Метаданные чатов, участники и ключи идемпотентности. Ожидаемый объем за 30 дней ~ 80 ГБ. | **Managed** (Yandex MDB).<br>Кластер: 1 мастер + 1 синхронная реплика в разных AZ. Диск 100 ГБ SSD. | RPO=0. При отказе зоны мастер переключается на реплику автоматически. Бэкапы раз в сутки. |
| **Redis** | Presence, кэш истории, дедупликация. Восстановимые данные. | **Managed** (Yandex MDB).<br>Кластер с репликацией. 50 ГБ RAM. | Данные эфемерны. При потере БД сервисы переживут холодный старт (кэш заполнится из Cassandra, presence восстановится по heartbeat). |
| **Cassandra** | История сообщений. 45 млн сообщений/сутки * 1 КБ = 45 ГБ/сутки. | **Self-hosted** в K8s.<br>3 узла (по 1 в каждой AZ), по 1 ТБ NVMe SSD. | RF=3, LOCAL_QUORUM. Выдерживает потерю 1 зоны без потери данных. Глубокое холодное хранение - в бэкапах. |
| **Kafka** | Очереди `message-events`, `presence-events`, `push-requests`. | **Self-hosted** в K8s (Strimzi).<br>3 брокера, по 500 ГБ SSD. | RF=3, min.insync.replicas=2. Выдерживает потерю 1 брокера/зоны. Retention 7 дней. |
| **Prometheus** | Метрики кластера (MONITORING). | **Self-hosted** в K8s (kube-prometheus-stack).<br>100 ГБ SSD. | Данные мониторинга, не критичны. |

## 3. Ресурсы приложений и реплики (REPLICAS)

| Сервис | Нагрузка в пик | Requests и limits | Производительность реплики и источник | Реплики в пик и настройки HPA |
| :--- | :--- | :--- | :--- | :--- |
| **Gateway** | 13 235 RPS | Req: 0.5 CPU, 512 MiB<br>Lim: 1 CPU, 1 GiB | 2000 RPS на под (оценка: Go/Envoy, легкая маршрутизация) | База: **7 подов**. В prod HPA по CPU (цель 70%). Мин: 3, Макс: 15. |
| **Message Service** | 2 605 RPS | Req: 1 CPU, 1 GiB<br>Lim: 2 CPU, 2 GiB | 500 RPS на под (оценка: запись в Cassandra + PG + Kafka) | База: **6 подов**. HPA по CPU (цель 75%). Мин: 3, Макс: 12.<br>*(+1 под канареечной версии)* |
| **Presence Service** | 10 000 RPS | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | 2000 RPS на под (оценка: быстрый SETEX в Redis) | База: **5 подов**. HPA по CPU (цель 70%). Мин: 3, Макс: 10. |
| **History Service** | 580 RPS | Req: 0.5 CPU, 512 MiB<br>Lim: 1 CPU, 1 GiB | 150 RPS на под (оценка: ответ 50 КБ, JSON-сериализация, чтение Cassandra) | База: **4 пода**. HPA по CPU (цель 70%). Мин: 3, Макс: 8. |
| **Delivery Worker** | 2 605 msg/s | Req: 0.5 CPU, 512 MiB<br>Lim: 1 CPU, 1 GiB | 500 msg/s на под (оценка: fan-out, вызовы Chat Service, Redis, Gateway) | База: **6 подов**. HPA по CPU (цель 80%). Мин: 3, Макс: 12. |
| **Notification Service** | 21 457 msg/s | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | 3000 msg/s на под (оценка: I/O-bound, HTTP-запросы в APNs/FCM) | База: **8 подов**. HPA по CPU (цель 80%). Мин: 3, Макс: 15. |
| **Chat Service** | ~100 RPS | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | 200 RPS на под (низкая нагрузка, работа с PG) | **Фиксировано 2 пода** (для отказоустойчивости). HPA выключен. |
| **Moderation Service** | 50 RPS | Req: 0.2 CPU, 256 MiB<br>Lim: 0.5 CPU, 512 MiB | 200 RPS на под (редкие ручные запросы) | **Фиксировано 2 пода** (для отказоустойчивости). HPA выключен. |

## 4. Суммарные запросы в кластере (REQUESTS)

Таблица учитывает максимальное количество подов (при одновременном срабатывании HPA на максимум), запросы саммих приложений, sidecar-прокси Istio (0.1 CPU, 128 MiB на под), а также инфраструктурные компоненты.

| Что размещается | Количество x requests | CPU | Память |
| :--- | :--- | :--- | :--- |
| **Gateway** | 15 подов x (0.5 CPU, 512 MiB + 0.1 CPU, 128 MiB) | 15 x 0.6 = **9.0 CPU** | 15 x 640 = **9600 MiB** |
| **Message Service (+ Canary)** | 13 подов x (1 CPU, 1 GiB + 0.1 CPU, 128 MiB) | 13 x 1.1 = **14.3 CPU** | 13 x 1152 = **14976 MiB** |
| **Presence Service** | 10 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 10 x 0.3 = **3.0 CPU** | 10 x 384 = **3840 MiB** |
| **History Service** | 8 подов x (0.5 CPU, 512 MiB + 0.1 CPU, 128 MiB) | 8 x 0.6 = **4.8 CPU** | 8 x 640 = **5120 MiB** |
| **Delivery Worker** | 12 подов x (0.5 CPU, 512 MiB + 0.1 CPU, 128 MiB) | 12 x 0.6 = **7.2 CPU** | 12 x 640 = **7680 MiB** |
| **Notification Service** | 15 подов x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 15 x 0.3 = **4.5 CPU** | 15 x 384 = **5760 MiB** |
| **Chat + Moderation** | 4 пода x (0.2 CPU, 256 MiB + 0.1 CPU, 128 MiB) | 4 x 0.3 = **1.2 CPU** | 4 x 384 = **1536 MiB** |
| **Cassandra** | 3 узла x (2 CPU, 8 GiB) | **6.0 CPU** | **24576 MiB** |
| **Kafka** | 3 брокера x (1 CPU, 4 GiB) | **3.0 CPU** | **12288 MiB** |
| **Istio (Ingress + Control Plane)** | Резерв платформы | **2.0 CPU** | **2048 MiB** |
| **Мониторинг** | Резерв платформы | **2.0 CPU** | **8192 MiB** |
| **ИТОГО** | | **57.0 CPU** | **~93.4 GiB** |

## 5. Размеры узлов и размещение (NODES)

Выбираем узлы в Yandex Cloud типа `standard-v3` (8 vCPU, 32 GiB RAM). 
Реально доступно для подов на узле: ~7.5 CPU и 30 GiB RAM (остальное забирает система).

Для обеспечения отказоустойчивости (SLO требует выживания при отказе одной AZ) и размещения ~57 CPU, берем по **4 узла в каждой из 3 зон** (итого 12 узлов).
Общая емкость кластера: 90 CPU, 360 GiB. 
При отказе 1 зоны остается 2 зоны (8 узлов): 60 CPU, 240 GiB, чего с запасом хватает для наших 57 CPU и 93.4 GiB.

| Проверка | Нужно CPU и памяти | Доступные узлы по зонам | Размещение подов |
| :--- | :--- | :--- | :--- |
| **Штатный режим (макс. HPA)** | 57.0 CPU / 93.4 GiB | 3 зоны x 4 узла (по 7.5 CPU, 30 GiB) | Все поды распределены равномерно благодаря `topologySpreadConstraints`. В каждой зоне ~19 CPU и ~31 GiB. |
| **После отказа 1 зоны** | 57.0 CPU / 93.4 GiB | 2 зоны x 4 узла (всего 60 CPU, 240 GiB) | Кластер продолжает работать. Поды из упавшей зоны пересоздаются на оставшихся 8 узлах. Запас CPU: 60 - 57 = 3 CPU. |

Для окружения **dev** используется 1 зона, 1 узел типа `standard-v3` (8 vCPU, 32 GiB), так как в dev отключен HPA и стоит по 1 реплике (суммарно ~5 CPU).

## 6. Настройки Helm-чартов (Umbrella)

Чарты находятся в каталоге `deploy/messenger/`. Используется один umbrella-чарт с шаблонами, которые итерируются по списку сервисов. Настройки для dev и prod задаются в файлах `values-dev.yaml` и `values-prod.yaml`.

**Согласованность с Istio (sidecar):**
1. Аннотация `proxy.istio.io/config: '{"holdApplicationUntilProxyStarts": true}'` в поде гарантирует, что контейнер приложения не запустится, пока прокси Istio не будет готов принимать трафик.
2. `preStop` hook в контейнере приложения (`sleep 5`) дает istio-proxy время, чтобы завершить обработку текущих запросов до того, как под будет убит.
3. `readinessProbe` проверяет эндпоинт `/healthz` приложения. Пока приложение не готово, K8s не направляет на него трафик.

**HPA и PDB:**
В `values-prod.yaml` включены HPA для Gateway, Message, Presence, History, Delivery, Notification (по метрике CPU, цели 70-80%) и PDB для всех сервисов (minAvailable: 2 или 3), чтобы гарантировать доступность при выводе узлов на обслуживание.

## 7. Инструкции по проверке

### Инструменты и версии
- Terraform: v1.5+ (или OpenTofu v1.6+)
- Helm: v3.14+
- kubeconform: v0.6.7+
- Kubernetes: v1.30.0

### 1. Проверка Helm-чартов приложений (из корня репозитория)
```bash
# Lint чарта для dev и prod
helm lint deploy/messenger -f deploy/messenger/values-dev.yaml
helm lint deploy/messenger -f deploy/messenger/values-prod.yaml

# Генерация манифестов и проверка схем
helm template messenger deploy/messenger -f deploy/messenger/values-dev.yaml | kubeconform -strict -kubernetes-version 1.30.0
helm template messenger deploy/messenger -f deploy/messenger/values-prod.yaml | kubeconform -strict -kubernetes-version 1.30.0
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
helm template istio-base base --repo https://istio-release.storage.googleapis.com/charts --version 1.22.0 --namespace istio-system | kubeconform -strict -kubernetes-version 1.30.0
helm template istiod istiod --repo https://istio-release.storage.googleapis.com/charts --version 1.22.0 --namespace istio-system | kubeconform -strict -kubernetes-version 1.30.0
helm template istio-ingress gateway --repo https://istio-release.storage.googleapis.com/charts --version 1.22.0 --namespace istio-system | kubeconform -strict -kubernetes-version 1.30.0

helm template kube-prometheus-stack kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts --version 58.2.1 --namespace monitoring -f infra/platform/monitoring-values-prod.yaml --include-crds | kubeconform -strict -kubernetes-version 1.30.0 -ignore-missing-schemas
```
*Примечание: для `kube-prometheus-stack` используется флаг `-ignore-missing-schemas`, так как CRD (Prometheus, ServiceMonitor и др.) не входят в стандартные схемы Kubernetes.*

### 5. Makefile

Все проверки можно запустить одной командой из корня репозитория: `make validate-all`.
