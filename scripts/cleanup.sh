#!/bin/bash
set -euo pipefail
if [[ ${1:-local} == local ]];then exec scripts/local.sh stop;fi
[[ $1 == single || $1 == multi ]]
[[ $(kubectl get namespace pheromone-v141 -o 'jsonpath={.metadata.labels.owner}') == pheromone-mini-v141 ]]
names=(mock-event-bus mock-data-pool node-scheduler runtime-1);if [[ $1 == multi ]];then names+=(runtime-2 runtime-3);fi
kubectl -n pheromone-v141 delete deployment "${names[@]}" --ignore-not-found
kubectl -n pheromone-v141 delete service mock-event-bus mock-data-pool node-scheduler runtime-1 --ignore-not-found
