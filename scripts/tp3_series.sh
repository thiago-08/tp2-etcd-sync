#!/usr/bin/env bash
# TP3: 3 repetições (sementes 1, 2, 3) de cada cenário da família F2.
# uso: scripts/tp3_series.sh [all | "cenário1 cenário2 ..."] [opções do tp3_run.py]
# ex.: scripts/tp3_series.sh all
#      scripts/tp3_series.sh "base m1-leader" --requests 20
set -u
cd "$(dirname "$0")/.."
PY=${PYTHON:-python}
scenarios=${1:-all}
shift || true
if [ "$scenarios" = "all" ]; then
  scenarios="base m1-leader m1-follower m2-leader m2-follower m3-leader m3-follower m3-ack-lost quorum-loss"
fi
for sc in $scenarios; do
  for seed in 1 2 3; do
    echo "=============== $sc | semente $seed ==============="
    $PY scripts/tp3_run.py --scenario "$sc" --seed "$seed" "$@" || echo "(execução $sc semente $seed REPROVOU — veja o log)"
  done
done
