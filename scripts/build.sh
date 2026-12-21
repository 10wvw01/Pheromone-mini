#!/bin/bash
set -euo pipefail
export CGO_ENABLED=1
mkdir -p build
go build -o build/ ./cmd/...
for x in a b c d;do go build -buildmode=plugin -o build/task_$x.so ./examples/plugins/task_$x; done
go build -buildmode=plugin -o build/load.so ./examples/plugins/load
sha256sum build/*
