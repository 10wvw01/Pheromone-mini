#!/bin/bash
set -euo pipefail
go list -f '{{.ImportPath}} {{join .Imports " "}}' ./... | python3 -c '
import sys
bad=[]
for row in sys.stdin:
 p,*imports=row.split()
 p=p.removeprefix("triggerEngine/")
 for dep in imports:
  d=dep.removeprefix("triggerEngine/")
  if p.startswith("pkg/") and d.startswith("internal/"):bad.append((p,d))
  if p.startswith("examples/plugins/") and dep.startswith("triggerEngine/") and d!="pkg/taskapi":bad.append((p,d))
  if p.startswith(("internal/node/","internal/runtime/","internal/mock/","internal/resource")):
   if d.startswith(("internal/adapter","internal/communication","net/http","github.com/minio","internal/platform/objectstore","internal/platform/pluginloader","internal/platform/resourceprobe")):bad.append((p,d))
   if p.startswith("internal/node/") and d.startswith("internal/runtime/") or p.startswith("internal/runtime/") and d.startswith("internal/node/"):bad.append((p,d))
  if p.endswith("noderesource") and d.startswith("internal/node/scheduler"):bad.append((p,d))
  if p.endswith("taskqueue") and d.startswith(("plugin","internal/platform")):bad.append((p,d))
  if p.endswith("scoring") and dep.startswith("triggerEngine/") and d!="pkg/contract":bad.append((p,d))
if bad:sys.exit(str(bad))
print("package dependency checks passed")'
