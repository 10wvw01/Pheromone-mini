set -euo pipefail
R=$(realpath "$(dirname "$0")")
for g in G0 G1 G2 G3 G4; do
 python3 -B scripts/v07-latency-analyze.py "$R/$g" >"$R/$g.analysis.log"
done
python3 -B "$R/verify.py" >"$R/verify.log"
python3 -B "$R/report.py"
