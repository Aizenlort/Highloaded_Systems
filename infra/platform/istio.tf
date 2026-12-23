# 1. Установка базовых CRD Istio
resource "helm_release" "istio_base" {
  name       = "istio-base"
  repository = "https://istio-release.storage.googleapis.com/charts"
  chart      = "base"
  version    = "1.22.0"
  namespace  = "istio-system"
  create_namespace = true
}

# 2. Установка Control Plane (istiod)
resource "helm_release" "istiod" {
  name       = "istiod"
  repository = "https://istio-release.storage.googleapis.com/charts"
  chart      = "istiod"
  version    = "1.22.0"
  namespace  = "istio-system"
  
  set {
    name  = "values.pilot.env.ENABLE_NATIVE_SIDECARS"
    value = "true"
  }

  # Зависимость гарантирует, что istiod установится после base
  depends_on = [helm_release.istio_base]
}

# 3. Установка Ingress Gateway (создаст облачный балансировщик)
resource "helm_release" "istio_gateway" {
  name       = "istio-ingress"
  repository = "https://istio-release.storage.googleapis.com/charts"
  chart      = "gateway"
  version    = "1.22.0"
  namespace  = "istio-system"

  set {
    name  = "service.type"
    value = "LoadBalancer"
  }

  set {
    name  = "service.loadBalancerIP"
    value = var.lb_ip
  }

  depends_on = [helm_release.istiod]
}
