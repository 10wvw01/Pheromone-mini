#!/bin/bash
set -euo pipefail
node=${NODE:-http://127.0.0.1:8080}
if [[ -z ${ADMIN_TOKEN:-} ]];then ADMIN_TOKEN=$(cat "${NS_HOME:?}/admin");fi
upload(){ curl --fail-with-body -sS -H @<(printf 'Authorization: Bearer %s\n' "$ADMIN_TOKEN") "$@"; }
for group in single_test dual_test demo_app background;do
 file=examples/scenarios/$group.json
 for so in $(python3 -c 'import json,sys;print(*(x["so_name"] for x in json.load(open(sys.argv[1]))["tasks"]))' "$file");do
 upload "$node/v1/artifacts" -F "group_name=$group" -F file=@build/"$so" -F abi_version=task-abi-v1 -F build_id=v1.3 -F go_version="$(go env GOVERSION)" -F os=linux -F arch="$(go env GOARCH)"
 done
 upload "$node/v1/event-task-groups" -H 'Content-Type: application/json' --data-binary @"$file"
done
