#!/bin/bash
set -euo pipefail
mode=${1:?single or multi}
[[ $mode == single || $mode == multi ]]
node=${NODE_HOSTNAME:?supply kubernetes.io/hostname value}
[[ $node =~ ^[a-zA-Z0-9.-]+$ ]]
ns=pheromone-v13
kubectl get nodes -l "kubernetes.io/hostname=$node" -o name | grep -q '^node/'
if ! kubectl get namespace "$ns" >/dev/null 2>&1;then
 kubectl create namespace "$ns"
 kubectl label namespace "$ns" owner=pheromone-mini-v13
fi
[[ $(kubectl get namespace "$ns" -o 'jsonpath={.metadata.labels.owner}') == pheromone-mini-v13 ]]
for name in ns-store ns-admin ns-reader;do kubectl -n "$ns" get secret "$name" -o name;done
kubectl kustomize "deploy/kubernetes/overlays/$mode-business-pod" | sed "s/NODE_PLACEHOLDER/$node/g" | kubectl apply -f -
if [[ $mode == single ]] && [[ -n $(kubectl -n "$ns" get deployment -l 'app in (runtime-2,runtime-3)' -o name) ]];then
 kubectl -n "$ns" scale deployment -l 'app in (runtime-2,runtime-3)' --replicas=0
fi
kubectl -n "$ns" rollout status deployment --timeout=150s
kubectl -n "$ns" get pods -o wide
