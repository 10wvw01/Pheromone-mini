#!/bin/bash
set -euo pipefail
base="${NS_HOME:?set NS_HOME to an isolated absolute directory}"
umask 077
mkdir -p "$base"
if [[ ! -f "$base/admin" ]];then openssl rand -hex 32 >"$base/admin";fi
if [[ ! -f "$base/env" ]];then
 printf 'MINIO_ENDPOINT=127.0.0.1:9000\nMINIO_ROOT_USER=%s\nMINIO_ROOT_PASSWORD=%s\n' "$(openssl rand -hex 8)" "$(openssl rand -hex 24)" >"$base/env"
fi
prefix=ns13-$(sha256sum <<<"$base"|cut -c1-12)
run(){
 unit=$1;shift;cred=env;if [[ $unit == p[123] ]];then cred=reader;fi
 sudo -n systemd-run --quiet -E "DIAGNOSTIC=${DIAGNOSTIC:-0}" --collect --unit="$prefix-$unit" --uid="$(id -u)" --working-directory="$base" -p "EnvironmentFile=$base/$cred" "$@"
}
wait_http(){
 for i in {1..120};do if curl -fs "$1" >/dev/null;then return;fi; sleep .25;done
 echo "unavailable $1" >&2;return 1
}
runtime(){
 port=$((18080+$1))
 run "p$1" -E "TRACE=${TRACE:-on}" -p "CPUQuota=$2%" -p "MemoryMax=$3"M -E "LISTEN=127.0.0.1:$port" -E "ENDPOINT=http://127.0.0.1:$port" -E "CACHE=${CACHE_ROOT:-$base}/cache$1" "$PWD/build/business-runtime"
 wait_http "http://127.0.0.1:$port/readyz"
}
node(){
 printf 'ADMIN_TOKEN=%s\n' "$(cat "$base/admin")" >"$base/admin.env"
 run scheduler -E "TRACE=${TRACE:-on}" -p "EnvironmentFile=$base/admin.env" "$PWD/build/node-scheduler"
 wait_http http://127.0.0.1:8080/readyz
}
stop(){ for u in "$@";do if systemctl is-active --quiet "$prefix-$u";then sudo -n systemctl stop "$prefix-$u";fi;done; }
case ${1:?start|multi|restart|stop|runtimes|halt|prefix} in
start)
 run minio "${MINIO_BIN:?}" server "$base/store" --address 127.0.0.1:9000 --console-address 127.0.0.1:9001
 wait_http http://127.0.0.1:9000/minio/health/ready
 scripts/minio-readonly.sh
 run bus -E "TRACE=${TRACE:-on}" "$PWD/build/mock-event-bus"
 wait_http http://127.0.0.1:8083/readyz
 run pool -E "TRACE=${TRACE:-on}" -E "RULES=$(cat config/data-event-rules.json)" "$PWD/build/mock-data-pool"
 wait_http http://127.0.0.1:8082/readyz
 node;runtime 1 100 512;;
multi) runtime 3 200 1024;python3 scripts/hold.py;runtime 2 150 1024;;
restart) stop scheduler;node;;
runtimes) runtime 1 100 512;;
halt) python3 scripts/retire.py;stop p1 p2 p3;;
stop) stop p1 p2 p3 scheduler pool bus minio;;
prefix) echo "$prefix";;
*) exit 2;;
esac
