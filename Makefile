# Reference implementation that runs locally. `make help` lists the targets.
SHELL := /bin/bash
CTX := colima-$(or $(COLIMA_PROFILE),ticketing)
K := kubectl --context $(CTX)
RPS ?= 3000
DURATION ?= 180
PODS ?= 6
COMPOSE := $(shell docker compose version >/dev/null 2>&1 && echo "docker compose" || echo "docker-compose")

.DEFAULT_GOAL := help
.PHONY: help build test lint check-reservation up redeploy down destroy info ports status loadtest stop-load prewarm baseline dlq dlq-redrive summary logs gitops-push

help:              ## list the targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

build:             ## compile every binary into bin/
	@go build -o bin/ ./cmd/... ./tools/...

test:              ## unit tests with the race detector, and the 80% coverage gate per internal package
	@./scripts/test.sh

lint:              ## golangci-lint (zero findings) and no //nolint anywhere
	@./scripts/lint.sh

check-reservation: ## one-minute check of the Redis inventory gate (needs only Docker)
	@cd tools/reservation-check && $(COMPOSE) up -d --build --wait redis api && \
	 $(COMPOSE) run --rm loadtest; rc=$$?; $(COMPOSE) down -v >/dev/null 2>&1; exit $$rc

up:                ## local stack: VM, k3s, Argo CD, Prometheus/Grafana, dependencies, services, port-forwards
	@./scripts/up.sh

redeploy:          ## after a Go change: rebuild the image, restart the Go deployments only (SVC=a,b for some)
	@SVC=$(SVC) ./scripts/redeploy.sh

down:              ## stop port-forwards and the VM (keeps state)
	@./scripts/down.sh

destroy:           ## delete the VM entirely
	@./scripts/down.sh --destroy

info:              ## URLs and credentials again
	@./scripts/info.sh

ports:             ## restart localhost port-forwards
	@./scripts/ports.sh start

status:            ## pods, HPA, Argo CD apps
	@$(K) -n ticketing get hpa,deploy,pods -o wide; $(K) -n argocd get applications

loadtest:          ## spike test from inside the cluster (RPS=3000 DURATION=180)
	@curl -fsS -XPOST localhost:8080/loadgen/start -d '{"rps":$(RPS),"duration_sec":$(DURATION),"ramp_sec":15,"read_ratio":0.7,"join_ratio":0.05,"pay_ratio":0.6}' && echo && \
	 echo "watch: $(K) -n ticketing get hpa,pods -w   |   Grafana http://localhost:3000   |   UI http://localhost:8080"

stop-load:         ## stop a running load test
	@curl -fsS -XPOST localhost:8080/loadgen/stop && echo

summary:           ## drop summary of the last load-test run: targets vs actual, pass/fail, capacity hint
	@curl -sS 'localhost:8080/ops/drop-summary?format=text'

prewarm:           ## scheduled drop: raise the HPA minimum before the sale (PODS=6); the HPA can still go up to its max
	@$(K) -n ticketing patch hpa purchase-service --type merge -p '{"spec":{"minReplicas":$(PODS)}}' && \
	 $(K) -n ticketing rollout status deploy/purchase-service --timeout=180s

baseline:          ## after the drop: back to 2 pods minimum (scale-down follows its 60 s window)
	@$(K) -n ticketing patch hpa purchase-service --type merge -p '{"spec":{"minReplicas":2}}'

dlq:               ## messages parked on checkout.dlq and payment.dlq, with their headers
	@for t in checkout.dlq payment.dlq; do echo "== $$t"; \
	 $(K) -n ticketing exec deploy/kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
	 --topic $$t --from-beginning --timeout-ms 3000 --property print.headers=true --property print.key=true 2>/dev/null || true; done

dlq-redrive:       ## republish every message parked on TOPIC (checkout.dlq | payment.dlq) to its source topic
	@test -n "$(TOPIC)" || { echo "usage: make dlq-redrive TOPIC=checkout.dlq|payment.dlq"; exit 1; }
	@curl -fsS -XPOST localhost:8080/v1/admin/dlq/redrive -d '{"topic":"$(TOPIC)"}' && echo

logs:              ## recent purchase-service logs
	@$(K) -n ticketing logs -l app=purchase-service --tail=50 --prefix

gitops-push:       ## push deploy/k8s to the in-cluster repo; Argo CD syncs it
	@./scripts/gitops-push.sh
