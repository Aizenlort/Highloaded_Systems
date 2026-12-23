SHELL := /bin/bash
.SHELLFLAGS := -e -o pipefail -c

.PHONY: validate-all validate-tf validate-tf-platform validate-apps validate-argocd validate-monitoring validate-rules validate-telemetry validate-istio

K8S_VERSION = 1.30.0
CRDS = https://raw.githubusercontent.com/datreeio/CRDs-catalog/main
SCHEMA_LOC = -schema-location default -schema-location "$(CRDS)/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
ISTIO_VERSION = 1.22.0
ISTIO_CACHE = .cache/istio-$(ISTIO_VERSION)

validate-all: validate-tf validate-tf-platform validate-apps validate-argocd validate-monitoring validate-rules validate-telemetry validate-istio
	@echo "==> All checks passed!"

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
	helm template messenger deploy/messenger -n messenger -f deploy/messenger/values-dev.yaml | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC)
	@echo "==> Validating Kubernetes manifests (prod)..."
	helm template messenger deploy/messenger -n messenger -f deploy/messenger/values-prod.yaml | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC)

validate-argocd:
	@echo "==> Validating Argo CD manifests..."
	kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) deploy/argocd/projects.yaml deploy/argocd/applications.yaml

validate-monitoring:
	@echo "==> Validating monitoring manifests..."
	kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) monitoring/scrape/podmonitor-ingress.yaml monitoring/scrape/podmonitor-istio-proxy.yaml monitoring/scrape/servicemonitor-apps.yaml monitoring/rules/sli-recording.yaml monitoring/rules/burn-rate-alerts.yaml

validate-telemetry:
	@echo "==> Validating Telemetry manifest..."
	kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) deploy/telemetry-gateway/telemetry.yaml

validate-rules:
	@echo "==> Checking Prometheus rules..."
	python3 -c "import yaml,sys; print(yaml.safe_dump(yaml.safe_load(open('monitoring/rules/sli-recording.yaml'))['spec']))" | promtool check rules /dev/stdin
	python3 -c "import yaml,sys; print(yaml.safe_dump(yaml.safe_load(open('monitoring/rules/burn-rate-alerts.yaml'))['spec']))" | promtool check rules /dev/stdin

validate-istio:
	@echo "==> Preparing Istio release $(ISTIO_VERSION)..."
	@mkdir -p .cache
	@if [ ! -d "$(ISTIO_CACHE)/manifests/charts/base" ]; then \
		curl -fsSL "https://github.com/istio/istio/releases/download/$(ISTIO_VERSION)/istio-$(ISTIO_VERSION)-linux-amd64.tar.gz" -o .cache/istio.tar.gz && \
		tar -xz -f .cache/istio.tar.gz -C .cache && \
		rm -f .cache/istio.tar.gz; \
	fi
	@echo "==> Validating Istio base..."
	helm template istio-base "$(ISTIO_CACHE)/manifests/charts/base" --namespace istio-system --include-crds --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC) -ignore-missing-schemas
	@echo "==> Validating Istio istiod..."
	helm template istiod "$(ISTIO_CACHE)/manifests/charts/istio-control/istio-discovery" --namespace istio-system --kube-version $(K8S_VERSION) | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC)
	@echo "==> Validating Istio gateway..."
	helm template istio-ingress "$(ISTIO_CACHE)/manifests/charts/gateway" --namespace istio-system --kube-version $(K8S_VERSION) --skip-schema-validation --set service.type=LoadBalancer | kubeconform -strict -kubernetes-version $(K8S_VERSION) $(SCHEMA_LOC)
