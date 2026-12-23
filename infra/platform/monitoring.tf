resource "helm_release" "kube_prometheus_stack" {
  name       = "kube-prometheus-stack"
  repository = "https://prometheus-community.github.io/helm-charts"
  chart      = "kube-prometheus-stack"
  version    = "58.2.1" # Фиксируем версию чарта
  namespace  = "monitoring"
  create_namespace = true

  # Подключаем файл значений, который зависит от окружения
  values = [
    file(var.monitoring_values_file)
  ]

  depends_on = [helm_release.istiod]
}
