resource "yandex_mdb_postgresql_cluster" "pg" {
  name        = "messenger-${var.env_name}-pg"
  environment = var.env_name == "prod" ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.k8s_network.id
  security_group_ids = [yandex_vpc_security_group.mdb_sg.id]

  config {
    version = "16"
    resources {
      resource_preset_id = var.env_name == "prod" ? "s2.medium" : "s2.micro"
      disk_size          = var.pg_disk_size
      disk_type_id       = "network-ssd"
    }
  }

  dynamic "host" {
    for_each = var.env_name == "prod" ? slice(yandex_vpc_subnet.k8s_subnet, 0, 2) : slice(yandex_vpc_subnet.k8s_subnet, 0, 1)
    content {
      zone      = host.value.zone
      subnet_id = host.value.id
    }
  }
}

resource "yandex_mdb_redis_cluster" "redis" {
  name        = "messenger-${var.env_name}-redis"
  environment = var.env_name == "prod" ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.k8s_network.id
  sharded     = false
  security_group_ids = [yandex_vpc_security_group.mdb_sg.id]

  config {
    version  = "7.0"
    password = "SuperSecretPassword123!"
  }

  resources {
    resource_preset_id = var.env_name == "prod" ? "s2.medium" : "s2.micro"
    disk_size          = var.redis_disk_size
  }

  dynamic "host" {
    for_each = var.env_name == "prod" ? slice(yandex_vpc_subnet.k8s_subnet, 0, 2) : slice(yandex_vpc_subnet.k8s_subnet, 0, 1)
    content {
      zone      = host.value.zone
      subnet_id = host.value.id
    }
  }
}
