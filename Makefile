# Tool versions are pinned here; nothing is installed on the machine: Go
# tools run with `go run pkg@version`, the others from pinned images.
GOLANGCI_LINT_VERSION := v2.16.0
GOVULNCHECK_VERSION   := v1.11.0
TRIVY_IMAGE           := aquasec/trivy:0.77.0
HELM_IMAGE            := alpine/helm:4.3.3
KUBECONFORM_IMAGE     := ghcr.io/yannh/kubeconform:v0.8.0
KUBERNETES_VERSION    := 1.34.0

SERVICES := order-service payment-service activation-service
COMPOSE  := docker compose

.DEFAULT_GOAL := help

.PHONY: help
help: ## List the available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

## --- Local environment ------------------------------------------------------

.PHONY: up
up: ## Build and start the whole stack (services, Redpanda, Postgres, Jaeger, Prometheus)
	$(COMPOSE) up --build --detach --wait

.PHONY: down
down: ## Stop the stack and delete its data
	$(COMPOSE) down --volumes --remove-orphans

.PHONY: logs
logs: ## Follow the logs of the three services
	$(COMPOSE) logs --follow $(SERVICES)

.PHONY: demo
demo: ## Create an order and follow it until it is activated
	@./scripts/demo.sh

.PHONY: replay-dlq
replay-dlq: ## Replay a dead-letter topic: make replay-dlq TOPIC=payment.succeeded
	@test -n "$(TOPIC)" || { echo "usage: make replay-dlq TOPIC=<topic>"; exit 2; }
	$(COMPOSE) run --rm --no-deps --entrypoint /replay-dlq order-service -topic $(TOPIC) -brokers redpanda:9092

## --- Quality ----------------------------------------------------------------

.PHONY: build
build: ## Compile every binary into ./bin
	go build -trimpath -o bin/ ./cmd/...

.PHONY: test
test: ## Unit tests with the race detector (no Docker needed)
	go test -race -cover ./...

.PHONY: test-integration
test-integration: ## Integration and end-to-end tests (testcontainers: needs Docker)
	go test -race -count=1 -tags integration ./...

.PHONY: lint
lint: ## golangci-lint with the strict configuration
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

.PHONY: vuln
vuln: ## Known vulnerabilities reachable from the code
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

## --- Images -----------------------------------------------------------------

.PHONY: images
images: ## Build the three service images
	@for service in $(SERVICES); do \
		docker build --build-arg SERVICE=$$service --tag go-event-orders/$$service:local . || exit 1; \
	done

.PHONY: scan
scan: images ## Trivy scan, failing on HIGH or CRITICAL vulnerabilities
	@for service in $(SERVICES); do \
		docker run --rm -v /var/run/docker.sock:/var/run/docker.sock $(TRIVY_IMAGE) image \
			--severity HIGH,CRITICAL --exit-code 1 --no-progress go-event-orders/$$service:local || exit 1; \
	done

## --- Kubernetes -------------------------------------------------------------

KUBECONFORM := docker run --rm -i $(KUBECONFORM_IMAGE) -strict -summary -kubernetes-version $(KUBERNETES_VERSION)
HELM        := docker run --rm -v "$(CURDIR)/deploy/helm:/charts:ro" -w /charts $(HELM_IMAGE)

.PHONY: helm-lint
helm-lint: ## Lint the Helm chart
	$(HELM) lint --strict go-event-orders

.PHONY: k8s-validate
k8s-validate: ## Validate the Kustomize and Helm manifests against the Kubernetes schemas
	kubectl kustomize deploy/k8s/base | $(KUBECONFORM)
	kubectl kustomize deploy/k8s/overlays/local | $(KUBECONFORM)
	$(HELM) template go-event-orders go-event-orders | $(KUBECONFORM)

.PHONY: check
check: lint test vuln helm-lint k8s-validate ## Everything CI runs, except the integration tests and the image scan
