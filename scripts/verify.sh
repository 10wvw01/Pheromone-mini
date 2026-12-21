#!/bin/bash
set -euo pipefail
go mod tidy
go vet ./...
go build ./cmd/...
scripts/check-architecture.sh
mkdir -p build
go test ./... -count=1 -coverprofile=build/coverage.out
go tool cover -func=build/coverage.out
go test -race ./internal/... -count=1
