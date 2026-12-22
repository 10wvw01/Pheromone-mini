#!/bin/bash
set -euo pipefail
mkdir -p build
export CGO_ENABLED=1
flags="-X triggerEngine/internal/platform/config.Commit=$(git rev-parse HEAD)"
for name in node-scheduler data-pool business-runtime; do
 go build -ldflags "$flags" -o build/$name ./cmd/$name
done
go build -ldflags "$flags" -buildmode=plugin -o build/libvoicetask.so ./examples/v150/plugin
python3 scripts/pack-images.py
