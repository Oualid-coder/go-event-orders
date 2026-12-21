# Backing services of go-event-orders, described as code.
#
# The Helm chart and the Kustomize manifests deploy the three Go services
# only: Kafka and PostgreSQL are external dependencies (see
# deploy/helm/go-event-orders/values.yaml). This module provisions those two
# dependencies locally, with Docker. In a real environment the same layout
# would point at managed services instead; the services would not change.

# Private network: the containers reach each other by name ("postgres",
# "redpanda"), exactly like in docker-compose.yml.
resource "docker_network" "this" {
  name = var.name_prefix
}

# --- PostgreSQL ---------------------------------------------------------------

# Generated once, then kept in the state. Never printed by plan or apply.
resource "random_password" "postgres_superuser" {
  length  = 32
  special = false
}

# `keep_locally`: `terraform destroy` removes the containers but leaves the
# images in the local cache (docker-compose uses the same ones).
resource "docker_image" "postgres" {
  name         = var.postgres_image
  keep_locally = true
}

# Named volume: the data survives a container replacement.
resource "docker_volume" "postgres_data" {
  name = "${var.name_prefix}-postgres-data"
}

resource "docker_container" "postgres" {
  name    = "${var.name_prefix}-postgres"
  image   = docker_image.postgres.image_id
  restart = "unless-stopped"

  env = ["POSTGRES_PASSWORD=${random_password.postgres_superuser.result}"]

  # One database and one role per service (docs/adr/0005). The script is
  # copied into the container, so the same file serves docker-compose and
  # Terraform. PostgreSQL runs it only when the data volume is empty.
  upload {
    file    = "/docker-entrypoint-initdb.d/init.sql"
    content = file("${path.module}/../deploy/local/postgres-init.sql")
  }

  volumes {
    volume_name    = docker_volume.postgres_data.name
    container_path = "/var/lib/postgresql/data"
  }

  networks_advanced {
    name    = docker_network.this.name
    aliases = ["postgres"]
  }

  # Published on the loopback interface only: nothing is exposed to the LAN.
  ports {
    internal = 5432
    external = var.postgres_host_port
    ip       = "127.0.0.1"
  }

  # The init script runs on a temporary server; only the final one listens
  # on TCP, so probe over TCP.
  healthcheck {
    test     = ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U postgres -d activations"]
    interval = "2s"
    timeout  = "2s"
    retries  = 30
  }

  # `terraform apply` returns only once the container is healthy.
  wait         = true
  wait_timeout = 120
}

# --- Redpanda (Kafka API) -----------------------------------------------------

resource "docker_image" "redpanda" {
  name         = var.redpanda_image
  keep_locally = true
}

resource "docker_container" "redpanda" {
  name    = "${var.name_prefix}-redpanda"
  image   = docker_image.redpanda.image_id
  restart = "unless-stopped"

  # Two listeners: "internal" for containers on the network, "external" for
  # clients on the host. Each one advertises the address its clients can reach.
  command = [
    "redpanda",
    "start",
    "--mode=dev-container",
    "--smp=1",
    "--kafka-addr=internal://0.0.0.0:9092,external://0.0.0.0:19092",
    "--advertise-kafka-addr=internal://redpanda:9092,external://localhost:${var.kafka_host_port}",
  ]

  networks_advanced {
    name    = docker_network.this.name
    aliases = ["redpanda"]
  }

  ports {
    internal = 19092
    external = var.kafka_host_port
    ip       = "127.0.0.1"
  }

  healthcheck {
    test     = ["CMD-SHELL", "rpk cluster health | grep -q 'Healthy:.*true'"]
    interval = "2s"
    timeout  = "5s"
    retries  = 30
  }

  wait         = true
  wait_timeout = 120
}
