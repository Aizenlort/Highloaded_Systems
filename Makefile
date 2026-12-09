.PHONY: validate-all validate-tf validate-tf-platform validate-apps

K8S_VERSION = 1.30.0

# Запуск всех проверок
validate-all: validate-tf validate-tf-platform validate-apps

# Проверка облачной инфраструктуры
validate-tf:
	@echo "==> Validating infra/terraform..."
	cd infra/terraform && terraform init -backend=false && terraform validate

# Проверка платформы (Istio, Prometheus)
validate-tf-platform:
	@echo "==> Validating infra/platform..."
	cd infra/platform && terraform init -backend=false && terraform validate

# Проверка Helm-чартов и манифестов
validate-apps:
	@echo "==> Linting Helm charts..."
	helm lint deploy/messenger -f deploy/messenger/values-dev.yaml
	helm lint deploy/messenger -f deploy/messenger/values-prod.yaml
	@echo "==> Validating Kubernetes manifests (dev)..."
	helm template messenger deploy/messenger -f deploy/messenger/values-dev.yaml | kubeconform -strict -kubernetes-version $(K8S_VERSION)
	@echo "==> Validating Kubernetes manifests (prod)..."
	helm template messenger deploy/messenger -f deploy/messenger/values-prod.yaml | kubeconform -strict -kubernetes-version $(K8S_VERSION)
	@echo "==> All checks passed!"
