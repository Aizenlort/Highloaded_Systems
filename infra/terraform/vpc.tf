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
