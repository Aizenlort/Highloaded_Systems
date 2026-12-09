resource "yandex_kubernetes_cluster" "k8s_cluster" {
  name       = "messenger-${var.env_name}-k8s"
  network_id = yandex_vpc_network.k8s_network.id

  master {
    regional {
      region = "ru-central1"
      dynamic "location" {
        for_each = yandex_vpc_subnet.k8s_subnet
        content {
          zone      = location.value.zone
          subnet_id = location.value.id
        }
      }
    }
    version   = var.k8s_version
    public_ip = true
  }

  service_account_id      = "ajeqqqqqqqqqqqqqqqqq" # Заглушка для валидации
  node_service_account_id = "ajeqqqqqqqqqqqqqqqqq" # Заглушка для валидации
}

resource "yandex_kubernetes_node_group" "k8s_nodes" {
  # Создаем отдельную группу узлов для каждой зоны из списка var.zones
  count      = length(var.zones)
  cluster_id = yandex_kubernetes_cluster.k8s_cluster.id
  name       = "messenger-${var.env_name}-nodes-${var.zones[count.index]}"
  version    = var.k8s_version

  instance_template {
    platform_id = "standard-v3"
    resources {
      memory = 16 # 16 ГБ RAM на узел (согласно расчетам)
      cores  = 4  # 4 vCPU на узел
    }
    boot_disk {
      type = "network-ssd"
      size = 50
    }
    network_interface {
      subnet_ids = [yandex_vpc_subnet.k8s_subnet[count.index].id]
    }
  }

  scale_policy {
    fixed_scale {
      size = 1 # 1 узел в каждой зоне (в prod будет 3 узла, в dev - 1)
    }
  }
}
