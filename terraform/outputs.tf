output "network" {
  description = "Docker network to attach a service container to."
  value       = docker_network.this.name
}

output "kafka_brokers" {
  description = "Value of KAFKA_BROKERS for a service running on the host."
  value       = "localhost:${var.kafka_host_port}"
}

output "postgres_address" {
  description = "PostgreSQL address from the host."
  value       = "127.0.0.1:${var.postgres_host_port}"
}

# Read it with `terraform output -raw postgres_superuser_password`.
output "postgres_superuser_password" {
  description = "Generated password of the postgres superuser."
  value       = random_password.postgres_superuser.result
  sensitive   = true
}
