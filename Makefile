GO ?= go
BIN ?= bin
.PHONY: build-node test-node demo-local demo-remote demo-recover demo-pending demo-mpsc demo-recover-commit
build-node:
	mkdir -p $(BIN)
	CGO_ENABLED=1 $(GO) build -o $(BIN)/queue-process ./cmd/queue-process
	CGO_ENABLED=1 $(GO) build -o $(BIN)/node-scheduler ./cmd/node-scheduler
	CGO_ENABLED=1 $(GO) build -o $(BIN)/business-demo ./cmd/business-demo
test-node:
	CGO_ENABLED=1 $(GO) test -count=1 ./internal/shmqueue ./internal/queue ./internal/journal ./internal/node ./internal/nodeconfig ./internal/local ./internal/processlease ./internal/mockdatasdk ./mockpool ./tests/nodeprocess
	CGO_ENABLED=1 $(GO) test -race -count=1 ./internal/shmqueue ./internal/queue ./internal/journal ./internal/node ./internal/nodeconfig ./internal/local ./internal/processlease ./internal/mockdatasdk ./mockpool ./tests/nodeprocess

demo-local: build-node
	bash scripts/demo.sh local
demo-remote: build-node
	bash scripts/demo.sh remote
demo-recover: build-node
	bash scripts/demo.sh recover

demo-pending: build-node
	bash scripts/demo.sh pending
demo-mpsc: build-node
	bash scripts/demo.sh mpsc
demo-recover-commit: build-node
	bash scripts/demo.sh recover-commit
