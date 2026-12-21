#!/bin/bash
set -euo pipefail
case ${1:-single} in
single) for b in single_test dual_test long;do python3 scripts/session.py "$b" 1;done;;
multi) python3 scripts/session.py demo 1;;
*) exit 2;;
esac
