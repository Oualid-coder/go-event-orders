# Exact versions, on purpose: the same Terraform and the same providers run
# on every machine and in CI. Provider checksums are recorded in
# .terraform.lock.hcl, which is committed. Upgrading is a deliberate change:
# edit the version here, run `make tf-lock`, review the diff.
terraform {
  required_version = "1.17.3"

  required_providers {
    # Talks to the local Docker daemon through its socket. No cloud account.
    docker = {
      source  = "kreuzwerker/docker"
      version = "4.7.0"
    }
    # Generates the PostgreSQL superuser password, so that no credential is
    # ever written in this repository.
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }

  # No backend block: the state is a local file (terraform.tfstate), ignored
  # by git because it contains the generated password in clear text. A shared
  # environment would use a remote backend with locking and encryption.
}

# Uses DOCKER_HOST when it is set, the default local socket otherwise.
provider "docker" {}
