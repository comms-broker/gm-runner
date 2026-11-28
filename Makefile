VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
REVISION ?= $(shell git rev-parse HEAD 2>/dev/null)
IMAGE ?= comms-broker/gm-runner
GOBIN ?= $(shell go env GOPATH)/bin
GOLANGCI_LINT ?= $(shell command -v golangci-lint 2>/dev/null || echo $(GOBIN)/golangci-lint)
GEN_PREFIX := github.com/comms-broker/gm-runner/internal/gen
export PATH := $(GOBIN):$(PATH)

CONFORMANCE := go test -count=1 -tags conformance -v -run TestConformance ./conformance/

.PHONY: check build vet test lint proto proto-check image memory conformance conformance-image

check: build vet test lint

build:
	go build ./...

vet:
	go vet ./...
	go vet -tags conformance ./conformance/

test:
	go test -race -count=1 ./...

lint:
	$(GOLANGCI_LINT) run ./...

proto:
	rm -rf internal/gen
	./proto/gen.sh internal/gen $(GEN_PREFIX)

proto-check:
	@tmp=$$(mktemp -d) && trap 'rm -rf "$$tmp"' EXIT && \
	./proto/gen.sh "$$tmp" $(GEN_PREFIX) && \
	diff -r "$$tmp" internal/gen && echo "internal/gen matches proto/"

image:
	docker build --build-arg VERSION=$(VERSION) --build-arg REVISION=$(REVISION) -t $(IMAGE):$(VERSION) -t $(IMAGE):latest .

memory:
	go test -count=1 -v -run TestMemoryOfTheBinaryStaysUnder128MiB ./internal/app/

conformance:
	CB_CONFORMANCE_IMAGE= $(CONFORMANCE)

conformance-image: image
	CB_CONFORMANCE_IMAGE=$(IMAGE):$(VERSION) $(CONFORMANCE)
