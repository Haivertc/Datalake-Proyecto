#!/usr/bin/env bash
# Corre la simulación completa del semestre y guarda cada salida (paso 7 de la guía).
set -euo pipefail
cd "$(dirname "$0")/../.."
E=evidencias/simulacion
paso() {  # paso <archivo> <comando...>: ejecuta, guarda la salida y anota el tiempo
  local out=$1; shift
  local t0=$(date +%s)
  echo "\$ $*" > "$E/$out"
  "$@" >> "$E/$out" 2>&1
  local t1=$(date +%s)
  echo "$out: $((t1 - t0)) s" >> "$E/tiempos.txt"
}
: > "$E/tiempos.txt"
paso 1_generate.txt python generate_semestre.py --root datalake_sim --start 2026-02-01 --days 181 --students 3000 --seed 42
du -sb datalake_sim/raw | awk '{printf "RAW: %.1f MB\n", $1/1048576}' >> "$E/tiempos.txt"
paso 2_collector.txt python collector.py --root datalake_sim --min-age-seconds 0
paso 3_report_antes.txt python report.py --root datalake_sim
paso 4_compact.txt python compact.py --root datalake_sim --today 2026-08-01
paso 5_report_despues.txt python report.py --root datalake_sim
echo "listo" >> "$E/tiempos.txt"
