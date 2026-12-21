variable "name_prefix" {
  description = "Prefix of every Docker object created here (network, volume, containers)."
  type        = string
  default     = "go-event-orders-tf"
}

# Host ports differ from the docker-compose ones (15432 and 19092), so this
# stack and `make up` can run side by side.
variable "postgres_host_port" {
  description = "Host port (bound to 127.0.0.1) mapped to PostgreSQL."
  type        = number
  default     = 25432

  validation {
    condition     = var.postgres_host_port >= 1024 && var.postgres_host_port <= 65535
    error_message = "postgres_host_port must be an unprivileged port (1024-65535)."
  }
}

variable "kafka_host_port" {
  description = "Host port (bound to 127.0.0.1) mapped to the Kafka API of Redpanda."
  type        = number
  default     = 29092

  validation {
    condition     = var.kafka_host_port >= 1024 && var.kafka_host_port <= 65535
    error_message = "kafka_host_port must be an unprivileged port (1024-65535)."
  }
}

# Images are pinned by digest: a tag can be moved, a digest cannot.
# Keep both in sync with docker-compose.yml.
variable "postgres_image" {
  description = "PostgreSQL image, pinned by digest."
  type        = string
  default     = "postgres:16.16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6"
}

variable "redpanda_image" {
  description = "Redpanda (Kafka API) image, pinned by digest."
  type        = string
  default     = "docker.redpanda.com/redpandadata/redpanda:v26.2.2@sha256:468bd13a9f2bd24794cb7fddc867c767fb1008b9a07b297b89fde48c564d7d96"
}
