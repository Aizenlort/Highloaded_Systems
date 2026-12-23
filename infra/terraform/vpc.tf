resource "yandex_vpc_network" "k8s_network" {
  name = "messenger-${var.env_name}-network"
}

resource "yandex_vpc_subnet" "k8s_subnet" {
  count          = length(var.zones)
  name           = "messenger-${var.env_name}-subnet-${var.zones[count.index]}"
  zone           = var.zones[count.index]
  network_id     = yandex_vpc_network.k8s_network.id
  v4_cidr_blocks = ["10.${count.index}.0.0/24"]
}

resource "yandex_vpc_security_group" "k8s_sg" {
  name       = "messenger-${var.env_name}-k8s-sg"
  network_id = yandex_vpc_network.k8s_network.id

  ingress {
    description    = "K8s intra-cluster (all 10.x subnets and pod IPs)"
    protocol       = "ANY"
    v4_cidr_blocks = ["10.0.0.0/8"]
  }
  ingress {
    description    = "Yandex LB health checks"
    protocol       = "TCP"
    v4_cidr_blocks = ["198.18.235.0/24", "198.18.248.0/24"]
  }
  ingress {
    description    = "Istio ingress HTTP"
    protocol       = "TCP"
    port           = 80
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
  ingress {
    description    = "Istio ingress HTTPS"
    protocol       = "TCP"
    port           = 443
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
  ingress {
    description    = "NodePort range from Yandex NLB"
    protocol       = "TCP"
    port           = 30000
    to_port        = 32767
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    description    = "Any outbound"
    protocol       = "ANY"
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "yandex_vpc_security_group" "mdb_sg" {
  name       = "messenger-${var.env_name}-mdb-sg"
  network_id = yandex_vpc_network.k8s_network.id

  ingress {
    description    = "K8s to PostgreSQL (6432)"
    protocol       = "TCP"
    port           = 6432
    v4_cidr_blocks = ["10.0.0.0/8"]
  }
  ingress {
    description    = "K8s to Redis (6379)"
    protocol       = "TCP"
    port           = 6379
    v4_cidr_blocks = ["10.0.0.0/8"]
  }
  egress {
    description    = "Any outbound"
    protocol       = "ANY"
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "yandex_vpc_address" "lb_ip" {
  name = "messenger-${var.env_name}-lb-ip"
  external_ipv4_address {
    zone_id = var.default_zone
  }
}
