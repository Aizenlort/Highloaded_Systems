resource "yandex_mdb_postgresql_cluster" "pg" {
  name        = "messenger-${var.env_name}-pg"
  environment = var.env_name == "prod" ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.k8s_network.id

  config {
    version = "16"
    resources {
      resource_preset_id = "s2.micro"
      disk_size          = var.pg_disk_size
      disk_type_id       = "network-ssd"
    }
  }

  dynamic "host" {
    for_each = yandex_vpc_subnet.k8s_subnet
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

  config {
    version  = "7.0"
    password = "SuperSecretPassword123!"
  }

  resources {
    resource_preset_id = "s2.micro"
    disk_size          = var.redis_disk_size
  }

  dynamic "host" {
    for_each = yandex_vpc_subnet.k8s_subnet
    content {
      zone      = host.value.zone
      subnet_id = host.value.id
    }
  }
}
