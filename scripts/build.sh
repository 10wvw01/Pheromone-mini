#!/bin/bash
set -euo pipefail
export CGO_ENABLED=1
mkdir -p build
go build -o build/ ./cmd/...
for x in a b c;do go build -buildmode=plugin -o build/task_$x.so ./examples/plugins/task_$x; done
sha256sum build/{node-scheduler,business-runtime,mock-event-bus,mock-data-pool,task_a.so,task_b.so,task_c.so}
