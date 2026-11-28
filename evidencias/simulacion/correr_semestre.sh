#!/usr/bin/env bash
# Corre la simulación completa del semestre y guarda cada salida (pasos 7 y 8 de la guía).
# Requiere que datalake_sim/ no tenga RAW pendiente (generate_semestre.py se niega a mezclar corridas).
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
paso 2_collector.txt python collector.py --root datalake_sim --min-age-seconds 0
paso 3_report_antes.txt python report.py --root datalake_sim
paso 4_compact.txt python compact.py --root datalake_sim --today 2026-08-02
paso 5_report_despues.txt python report.py --root datalake_sim
paso 6_export_agregados.txt python export_agregados.py --root datalake_sim --out agregados
paso 7_build_dashboard.txt python build_dashboard.py
paso 8_analisis_semestre.txt python analisis_semestre.py --root datalake_sim
for q in q1 q3 q7 q9; do paso "9_$q.txt" python queries.py --root datalake_sim --only "$q"; done
echo "listo" >> "$E/tiempos.txt"
