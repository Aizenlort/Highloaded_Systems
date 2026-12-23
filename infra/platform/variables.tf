variable "kubeconfig_path" {
  description = "Path to the kubeconfig file"
  type        = string
  default     = "~/.kube/config"
}

variable "env_name" {
  description = "Environment name (dev or prod)"
  type        = string
}

variable "monitoring_values_file" {
  description = "Path to the monitoring values file"
  type        = string
}
