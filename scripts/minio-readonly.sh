#!/bin/bash
set -euo pipefail
umask 077
base=${NS_HOME:?}
if [[ -s "$base/reader" ]];then exit 0;fi
source "$base/env"
export MC_HOST_lab="http://$MINIO_ROOT_USER:$MINIO_ROOT_PASSWORD@$MINIO_ENDPOINT"
export MC_CONFIG_DIR="$base/mc"
"${MC_BIN:-mc}" --json admin user svcacct add lab "$MINIO_ROOT_USER" --policy config/runtime-policy.json | python3 -c '
import json,sys
r=json.load(sys.stdin)
if r.get("status")!="success":sys.exit("MinIO read-only provisioning failed")
print("MINIO_ENDPOINT=127.0.0.1:9000")
print("MINIO_ROOT_USER="+r["accessKey"])
print("MINIO_ROOT_PASSWORD="+r["secretKey"])' >"$base/reader.new"
mv "$base/reader.new" "$base/reader"
