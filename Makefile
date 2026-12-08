GO ?= go
BIN ?= bin
.PHONY: build-node test-node
build-node:
	mkdir -p $(BIN)
	CGO_ENABLED=1 $(GO) build -o $(BIN)/queue-process ./cmd/queue-process
	CGO_ENABLED=1 $(GO) build -o $(BIN)/node-scheduler ./cmd/node-scheduler
test-node:
	CGO_ENABLED=1 $(GO) test -count=1 ./internal/shmqueue ./internal/queue ./internal/journal ./internal/node ./internal/nodeconfig ./internal/local ./internal/processlease ./mockpool ./tests/nodeprocess
	CGO_ENABLED=1 $(GO) test -race -count=1 ./internal/shmqueue ./internal/queue ./internal/journal ./internal/node ./internal/nodeconfig ./internal/local ./internal/processlease ./mockpool ./tests/nodeprocess
