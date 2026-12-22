variable "cloud_id" {
  description = "Yandex Cloud ID"
  type        = string
  default     = "b1gxxxxxxxxxxxxxxxx" # Заглушка для валидации
}

variable "folder_id" {
  description = "Yandex Cloud Folder ID"
  type        = string
  default     = "b1gxxxxxxxxxxxxxxxx" # Заглушка для валидации
}

variable "default_zone" {
  description = "Default availability zone"
  type        = string
  default     = "ru-central1-a"
}

variable "env_name" {
  description = "Environment name (dev or prod)"
  type        = string
}

variable "zones" {
  description = "List of availability zones to use"
  type        = list(string)
}

variable "k8s_version" {
  description = "Kubernetes version"
  type        = string
  default     = "1.30"
}

variable "pg_disk_size" {
  description = "PostgreSQL disk size in GB"
  type        = number
}

variable "redis_disk_size" {
  description = "Redis disk size in GB"
  type        = number
}

variable "nodes_per_zone" {
  description = "Number of worker nodes in each availability zone"
  type        = number
  default     = 4
}

variable "node_cores" {
  description = "vCPU per worker node"
  type        = number
  default     = 16
}

variable "node_memory" {
  description = "RAM per worker node in GB"
  type        = number
  default     = 64
}

variable "node_disk_size" {
  description = "Boot disk size per worker node in GB"
  type        = number
  default     = 100
}
