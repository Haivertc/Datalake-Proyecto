#!/usr/bin/env python3
"""Verificación de la simulación del semestre sobre <root>/lake (DuckDB, UTC).

Comprueba que se vean los picos y que cada época se comporte distinto: pico de
POST /api/inscripciones por minuto frente al promedio, repunte del último día,
201 / 409 / 503 por época, semana frente a fin de semana, latencia y errores en
el pico frente a lo normal, mezcla de peticiones por época y réplicas en el pico.
Las fechas y horas se muestran en hora de Colombia (UTC-5), como el calendario.

  python analisis_semestre.py --root datalake_sim [--export DIR]
"""
from __future__ import annotations

import argparse
import sys

import lakelib as L
import queries
from generate_semestre import PARAMS

COT = "(ts - INTERVAL 5 HOUR)"   # hora de Colombia


def epoch_case(params=PARAMS) -> str:
    whens = " ".join(f"WHEN strftime({COT}, '%m-%d') BETWEEN '{a}' AND '{b}' THEN '{e}'"
                     for a, b, e in params["calendario"])
    return f"CASE {whens} ELSE 'fuera' END"


EPOCA = epoch_case()
ORDEN = "CASE epoca WHEN 'preinicio' THEN 1 WHEN 'inscripcion' THEN 2 WHEN 'adicion' THEN 3 " \
        "WHEN 'clases' THEN 4 WHEN 'parciales' THEN 5 WHEN 'semana_santa' THEN 6 WHEN 'cierre' THEN 7 ELSE 8 END"
POST_INSC = "service = 'gateway' AND method = 'POST' AND route = '/api/inscripciones'"

CHECKS = {
    "pico_minuto": ("Minutos con más POST /api/inscripciones en el gateway (hora Colombia)", f"""
        SELECT strftime(date_trunc('minute', {COT}), '%Y-%m-%d %H:%M') AS minuto_cot, count(*) AS post_por_min,
               count(*) FILTER (WHERE status = 201) AS r201,
               count(*) FILTER (WHERE status = 409 AND error_type = 'CupoAgotado') AS r409,
               count(*) FILTER (WHERE status IN (502, 503)) AS r5xx
        FROM dlk WHERE {POST_INSC}
        GROUP BY 1 ORDER BY post_por_min DESC, minuto_cot LIMIT 5"""),
    "promedio_minuto": ("POST /api/inscripciones por minuto: pico frente al promedio", f"""
        WITH m AS (SELECT date_trunc('minute', ts) AS minuto, count(*) AS n FROM dlk WHERE {POST_INSC} GROUP BY 1),
        rango AS (SELECT min(ts) AS a, max(ts) AS b FROM dlk)
        SELECT max(n) AS pico_post_min,
               round(sum(n) / (SELECT date_diff('minute', a, b) + 1 FROM rango), 3) AS promedio_semestre,
               round(sum(n) FILTER (WHERE strftime(minuto - INTERVAL 5 HOUR, '%m-%d') BETWEEN '02-09' AND '02-13')
                     / (5 * 1440.0), 2) AS promedio_ventana_9_13_feb,
               round(avg(n), 2) AS promedio_minutos_con_post,
               round(max(n) / (sum(n) FILTER (WHERE strftime(minuto - INTERVAL 5 HOUR, '%m-%d') BETWEEN '02-09' AND '02-13')
                     / (5 * 1440.0)), 1) AS veces_sobre_ventana
        FROM m"""),
    "pico_hora": ("Horas con más tráfico en el gateway (hora Colombia)", f"""
        SELECT strftime(date_trunc('hour', {COT}), '%Y-%m-%d %H:00') AS hora_cot, count(*) AS peticiones,
               round(count(*) / 60.0, 1) AS por_minuto
        FROM dlk WHERE service = 'gateway' GROUP BY 1 ORDER BY peticiones DESC LIMIT 5"""),
    "apertura_y_repunte": ("Concentración de la apertura y repunte del último día (201 en el gateway)", f"""
        WITH v AS (SELECT {COT} AS t FROM dlk WHERE {POST_INSC} AND status = 201
                   AND strftime({COT}, '%m-%d') BETWEEN '02-09' AND '02-13')
        SELECT count(*) AS inscritas_ventana,
               count(*) FILTER (WHERE strftime(t, '%m-%d') = '02-09' AND hour(t) BETWEEN 8 AND 10) AS primeras_3h,
               round(100.0 * count(*) FILTER (WHERE strftime(t, '%m-%d') = '02-09' AND hour(t) BETWEEN 8 AND 10)
                     / count(*), 1) AS pct_primeras_3h,
               count(*) FILTER (WHERE strftime(t, '%m-%d') = '02-12' AND hour(t) BETWEEN 14 AND 17) AS dia12_14a18,
               count(*) FILTER (WHERE strftime(t, '%m-%d') = '02-13' AND hour(t) BETWEEN 14 AND 17) AS dia13_14a18
        FROM v"""),
    "por_epoca": ("Por época: tráfico e inscripciones en el gateway", f"""
        WITH d AS (SELECT {EPOCA} AS epoca, * FROM dlk WHERE service = 'gateway')
        SELECT epoca, count(DISTINCT CAST({COT} AS DATE)) AS dias,
               round(count(*) / count(DISTINCT CAST({COT} AS DATE))) AS peticiones_por_dia,
               count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones' AND status = 201) AS insc_201,
               count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones' AND status = 409
                                AND error_type = 'CupoAgotado') AS insc_409_cupo,
               count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones' AND status IN (502, 503)) AS insc_5xx,
               count(*) FILTER (WHERE method = 'DELETE' AND route = '/api/inscripciones/:id') AS cancelaciones,
               count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones/:id/notas') AS notas,
               count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones/:id/historial') AS historial
        FROM d GROUP BY epoca ORDER BY {ORDEN}"""),
    "semana_vs_finde": ("Clases: peticiones por día entre semana frente a fin de semana", f"""
        WITH d AS (SELECT CAST({COT} AS DATE) AS dia, count(*) AS n FROM dlk
                   WHERE service = 'gateway' AND {EPOCA} = 'clases' GROUP BY 1)
        SELECT round(avg(n) FILTER (WHERE isodow(dia) <= 5)) AS lunes_a_viernes,
               round(avg(n) FILTER (WHERE isodow(dia) >= 6)) AS sabado_domingo,
               round(avg(n) FILTER (WHERE isodow(dia) >= 6) / avg(n) FILTER (WHERE isodow(dia) <= 5), 2) AS proporcion
        FROM d"""),
    "perfil_horario": ("Peticiones por hora de Colombia (gateway, todo el semestre)", f"""
        SELECT hour({COT}) AS hora_cot, count(*) AS peticiones,
               round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct
        FROM dlk WHERE service = 'gateway' GROUP BY 1 ORDER BY 1"""),
    "calidad_pico": ("Latencia y errores de POST /api/inscripciones: pico de apertura frente a lo normal", f"""
        WITH d AS (SELECT CASE WHEN strftime({COT}, '%m-%d') = '02-09' AND hour({COT}) BETWEEN 8 AND 10
                               THEN '1 pico (9 feb 8-11 h)' ELSE '2 resto del semestre' END AS momento, *
                   FROM dlk WHERE {POST_INSC})
        SELECT momento, count(*) AS peticiones,
               round(quantile_cont(latency_ms, 0.5), 1) AS p50_ms, round(quantile_cont(latency_ms, 0.95), 1) AS p95_ms,
               round(100.0 * count(*) FILTER (WHERE status = 409) / count(*), 1) AS pct_409,
               round(100.0 * count(*) FILTER (WHERE status >= 500) / count(*), 2) AS pct_5xx
        FROM d GROUP BY 1 ORDER BY 1"""),
    "calidad_servicio_pico": ("Latencia p95 por servicio: minutos del pico frente a lo normal", f"""
        SELECT service,
               round(quantile_cont(latency_ms, 0.95) FILTER (WHERE strftime({COT}, '%m-%d') = '02-09'
                     AND hour({COT}) = 8), 1) AS p95_pico_ms,
               round(quantile_cont(latency_ms, 0.95) FILTER (WHERE {EPOCA} = 'clases'), 1) AS p95_clases_ms
        FROM dlk GROUP BY 1 ORDER BY 1"""),
    "replicas": ("Instancias distintas por servicio: día de apertura frente a un día de clases", f"""
        SELECT service,
               count(DISTINCT instance) FILTER (WHERE strftime({COT}, '%m-%d') = '02-09') AS apertura_9_feb,
               count(DISTINCT instance) FILTER (WHERE strftime({COT}, '%m-%d') = '04-15') AS clases_15_abr
        FROM dlk GROUP BY 1 ORDER BY 1"""),
    "mezcla_por_epoca": ("Mezcla de peticiones del gateway por época (% de cada época)", f"""
        WITH d AS (SELECT {EPOCA} AS epoca, method || ' ' || route AS ruta FROM dlk WHERE service = 'gateway'),
        t AS (SELECT epoca, ruta, count(*) AS n, row_number() OVER (PARTITION BY epoca ORDER BY count(*) DESC, ruta) AS rk,
                     round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY epoca), 1) AS pct
              FROM d GROUP BY 1, 2)
        SELECT epoca, rk, ruta, n, pct FROM t WHERE rk <= 4 ORDER BY {ORDEN.replace('epoca', 't.epoca')}, rk"""),
    "roles": ("Roles en el lago (Autenticación solo tiene ADMIN y ESTUDIANTE)", """
        SELECT coalesce(role, '(sin usuario)') AS role, count(*) AS lineas, count(DISTINCT user_hash) AS usuarios
        FROM dlk GROUP BY 1 ORDER BY 2 DESC"""),
}


def run_all(root, names=None):
    con = queries.connect(root)
    if con is None:
        return None
    out = {}
    for name in names or CHECKS:
        cur = con.execute(CHECKS[name][1])
        out[name] = ([d[0] for d in cur.description], cur.fetchall())
    return out


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(description="Verifica picos y épocas de la simulación del semestre.",
                                epilog="Ejemplo: python analisis_semestre.py --root datalake_sim")
    p.add_argument("--root", required=True, help="carpeta raíz del datalake simulado (contiene lake/)")
    p.add_argument("--only", choices=sorted(CHECKS), help="solo este análisis")
    p.add_argument("--export", metavar="DIR", help="escribir cada resultado como CSV en DIR")
    args = p.parse_args(argv)
    res = run_all(args.root, [args.only] if args.only else None)
    if res is None:
        print(f"No hay archivos Parquet en {L.lake_dir(args.root)}.")
        return 0
    for name, (headers, rows) in res.items():
        print(f"\n== {name}: {CHECKS[name][0]}")
        L.print_table(headers, rows)
        if args.export:
            queries.export_csv(args.export, name, headers, rows)
    return 0


if __name__ == "__main__":
    sys.exit(main())
