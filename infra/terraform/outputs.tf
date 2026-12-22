output "k8s_cluster_id" {
  value = yandex_kubernetes_cluster.k8s_cluster.id
}

output "k8s_cluster_external_v4_endpoint" {
  value = yandex_kubernetes_cluster.k8s_cluster.master[0].external_v4_endpoint
}

output "lb_external_ip" {
  value = yandex_vpc_address.lb_ip.external_ipv4_address[0].address
}
