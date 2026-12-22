.PHONY: validate-all validate-tf validate-tf-platform validate-apps validate-istio validate-monitoring validate-stateful

K8S_VERSION      = 1.30.0
CRDS             = https://raw.githubusercontent.com/datreeio/CRDs-catalog/main
SCHEMA_LOC        = -schema-location default -schema-location "$(CRDS)/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
ISTIO_VERSION    = 1.22.0
MONITORING_VERSION = 58.2.1

validate-all: validate-tf validate-tf-platform validate-apps validate-istio validate-monitoring validate-stateful

validate-tf:
	@echo "==> Validating infra/terraform..."
	cd infra/terraform && terraform init -backend=false && terraform validate

validate-tf-platform:
	@echo "==> Validating infra/platform..."
	cd infra/platform && terraform init -backend=false && terraform validate

validate-apps:
	@echo "==> Linting Helm charts..."
	helm lint deploy/messenger -f deploy/messenger/values-dev.yaml
	helm lint deploy/messenger -f deploy/messenger/values-prod.yaml
	@echo "==> Validating Kubernetes manifests (dev)..."
	helm template messenger deploy/messenger -f deploy/messenger/values-dev.yaml --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC)
	@echo "==> Validating Kubernetes manifests (prod)..."
	helm template messenger deploy/messenger -f deploy/messenger/values-prod.yaml --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC)

validate-istio:
	@echo "==> Validating Istio base..."
	helm template istio-base base --repo https://istio-release.storage.googleapis.com/charts --version $(ISTIO_VERSION) --namespace istio-system --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) -ignore-missing-schemas
	@echo "==> Validating Istio istiod..."
	helm template istiod istiod --repo https://istio-release.storage.googleapis.com/charts --version $(ISTIO_VERSION) --namespace istio-system --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) -ignore-missing-schemas
	@echo "==> Validating Istio gateway..."
	helm template istio-ingress gateway --repo https://istio-release.storage.googleapis.com/charts --version $(ISTIO_VERSION) --namespace istio-system --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) -ignore-missing-schemas

validate-monitoring:
	@echo "==> Validating kube-prometheus-stack (dev)..."
	helm template kube-prometheus-stack kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts --version $(MONITORING_VERSION) --namespace monitoring -f infra/platform/monitoring-values-dev.yaml --include-crds --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) -ignore-missing-schemas
	@echo "==> Validating kube-prometheus-stack (prod)..."
	helm template kube-prometheus-stack kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts --version $(MONITORING_VERSION) --namespace monitoring -f infra/platform/monitoring-values-prod.yaml --include-crds --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) -ignore-missing-schemas
	@echo "==> All checks passed!"

validate-stateful:
	@echo "==> Validating Cassandra and Kafka manifests..."
	kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) deploy/cassandra/statefulset.yaml deploy/cassandra/service.yaml deploy/kafka/statefulset.yaml deploy/kafka/service.yaml
