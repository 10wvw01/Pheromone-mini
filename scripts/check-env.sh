#!/bin/bash
set -euo pipefail
uname -a
go version
go env GOARCH GOOS CGO_ENABLED CC GOTOOLCHAIN
git --version
gcc -dumpversion
stat -fc %T /sys/fs/cgroup
cat /proc/self/cgroup
nproc
free -m
if [[ ${1:-local} == cluster ]];then
 docker version
 kubectl version
 kubectl get nodes -o wide
 kubectl get pods -A
else
 command -v systemd-run
 "${MINIO_BIN:-minio}" --version
 "${MC_BIN:-mc}" --version
fi
