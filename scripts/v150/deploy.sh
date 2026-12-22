#!/bin/bash
set -euo pipefail
k() { sudo k3s kubectl "$@"; }
node=${NODE_NAME:-$(k get nodes -o jsonpath='{.items[0].metadata.labels.kubernetes\.io/hostname}')}
test -n "$node"
base=/srv/pheromone-mini/v1.5.0
ipc=/run/pheromone-mini/v1.5.0/ipc
sudo install -d -m 0770 -o 15000 -g 15000 "$ipc" "$ipc/runtime"
sudo install -d -m 0755 "$base/so"
sudo k3s ctr images import build/pheromone-mini.tar
k create ns pheromone-v150 --dry-run=client -o yaml | k apply -f -
k -n pheromone-v150 delete deployment -l app=pheromone-mini --ignore-not-found --cascade=foreground --wait
sudo install -m 0444 examples/v150/app.json "$base/app.json"
sudo install -m 0444 build/libvoicetask.so "$base/so/"
sed "s/NODE_HOSTNAME/$node/g" deploy/kubernetes/v150.yaml | k apply -f -
k -n pheromone-v150 wait --for=condition=Available deployment --all --timeout=120s
k -n pheromone-v150 get pods -o wide
