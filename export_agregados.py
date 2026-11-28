#!/usr/bin/env python3
"""Agregados del semestre simulado para el artefacto de analítica (paso 8,
sección 11 de docs/guia_datalake.pdf).

Corre consultas DuckDB sobre <root>/lake (SET TimeZone='UTC') y escribe en --out
un CSV por vista más metadata.json. Las fechas y horas de las vistas se expresan
en hora de Colombia (UTC-5), porque el calendario académico está definido así;
cada CSV lo dice en el nombre de la columna (fecha_cot, hora_cot, minuto_cot).

  python export_agregados.py --root datalake_sim --out agregados
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import lakelib as L
import queries
import report
from generate_semestre import MANIFEST, PARAMS

COT = "(ts - INTERVAL 5 HOUR)"
FECHA = f"CAST({COT} AS DATE)"
HORA = f"hour({COT})"
POST_INSC = "service = 'gateway' AND method = 'POST' AND route = '/api/inscripciones'"
CATALOGO = "service = 'gateway' AND method = 'GET' AND (route LIKE '/api/materias%' OR route LIKE '/api/cursos%')"

# Supuestos de los hallazgos que NO salen del lago: se declaran aquí y viajan en
# metadata.json para que el dashboard los muestre como supuestos.
SUPUESTOS_HALLAZGOS = {
    "margen_capacidad": 0.30,                 # margen sobre el pico para dimensionar réplicas
    "precio_almacenamiento_usd_gb_mes": 0.023,  # S3 Standard, referencia pública (us-east-1)
    "retencion_dias_datos_reales": 30,        # regla de retención del bucket (guía, paso 5)
    "bytes_por_fila_bd": 500,                 # fila de inscripción/nota/historial con índices
    "minutos_por_cohorte": 30,                # apertura escalonada
    "ttl_cache_gateway_s": 120,               # CACHE_TTL_SEGUNDOS por defecto del Gateway (application.properties)
    "definicion_hora_pico": "horas (fecha y hora de Colombia) cuyo tráfico del gateway está en el percentil 99 o más",
    "definicion_dia_pico": "días cuyo tráfico del gateway supera el percentil 95 de los días del semestre",
}


def epoca_de(expr: str, params=PARAMS) -> str:
    """CASE SQL que da la época del calendario para una fecha u hora de Colombia."""
    whens = " ".join(f"WHEN strftime({expr}, '%m-%d') BETWEEN '{a}' AND '{b}' THEN '{e}'"
                     for a, b, e in params["calendario"])
    return f"CASE {whens} ELSE 'fuera' END"


def views(epoca: str) -> dict[str, str]:
    return {
        # a) Tráfico (por día y servicio; los días pico se marcan con el p95 del gateway)
        "trafico_diario": f"""
            WITH d AS (SELECT {FECHA} AS fecha_cot, service, count(*) AS peticiones,
                              count(*) FILTER (WHERE status = 409) AS r409,
                              count(*) FILTER (WHERE status >= 500) AS r5xx
                       FROM dlk GROUP BY 1, 2),
            g AS (SELECT quantile_cont(peticiones, 0.95) AS p95 FROM d WHERE service = 'gateway')
            SELECT d.fecha_cot, {epoca_de('CAST(d.fecha_cot AS TIMESTAMP)')} AS epoca,
                   d.service, d.peticiones, d.r409, d.r5xx,
                   (d.service = 'gateway' AND d.peticiones > g.p95) AS es_pico, round(g.p95) AS p95_gateway
            FROM d, g ORDER BY 1, 3""",
        # f) Patrón horario y semanal (granular por fecha para que el filtro de fechas aplique)
        "trafico_horario": f"""
            SELECT {FECHA} AS fecha_cot, {HORA} AS hora_cot, service, count(*) AS peticiones
            FROM dlk GROUP BY ALL ORDER BY 1, 2, 3""",
        "matriz_semana_hora": f"""
            SELECT isodow({COT}) AS dia_semana_iso, {HORA} AS hora_cot, count(*) AS peticiones
            FROM dlk WHERE service = 'gateway' GROUP BY ALL ORDER BY 1, 2""",
        # b) Picos de inscripción
        "picos_serie_minuto": f"""
            WITH v AS (
                SELECT 'apertura_9_feb' AS ventana, TIMESTAMP '2026-02-09 07:30' AS a, TIMESTAMP '2026-02-09 12:00' AS b
                UNION ALL SELECT 'repunte_13_feb', TIMESTAMP '2026-02-13 13:00', TIMESTAMP '2026-02-13 19:00'),
            m AS (SELECT ventana, unnest(generate_series(a, b, INTERVAL 1 MINUTE)) AS minuto FROM v),
            p AS (SELECT date_trunc('minute', CAST({COT} AS TIMESTAMP)) AS minuto, count(*) AS post,
                         count(*) FILTER (WHERE status = 201) AS r201,
                         count(*) FILTER (WHERE status = 409) AS r409,
                         count(*) FILTER (WHERE status >= 500) AS r5xx
                  FROM dlk WHERE {POST_INSC} GROUP BY 1)
            SELECT m.ventana, strftime(m.minuto, '%Y-%m-%d %H:%M') AS minuto_cot,
                   coalesce(p.post, 0) AS post, coalesce(p.r201, 0) AS r201,
                   coalesce(p.r409, 0) AS r409, coalesce(p.r5xx, 0) AS r5xx
            FROM m LEFT JOIN p USING (minuto) ORDER BY 1, 2""",
        "picos_resumen": f"""
            WITH pm AS (SELECT date_trunc('minute', {COT}) AS minuto, count(*) AS n,
                               count(*) FILTER (WHERE status = 201) AS r201,
                               count(*) FILTER (WHERE status = 409) AS r409,
                               count(*) FILTER (WHERE status >= 500) AS r5xx
                        FROM dlk WHERE {POST_INSC} GROUP BY 1),
            top AS (SELECT * FROM pm ORDER BY n DESC, minuto LIMIT 1),
            hg AS (SELECT date_trunc('hour', {COT}) AS hora, count(*) AS n FROM dlk
                   WHERE service = 'gateway' GROUP BY 1 ORDER BY n DESC, hora LIMIT 1),
            ins AS (SELECT date_trunc('minute', {COT}) AS minuto, count(*) AS n FROM dlk
                    WHERE service = 'inscripciones' GROUP BY 1 ORDER BY n DESC, minuto LIMIT 1),
            rango AS (SELECT date_diff('minute', min(ts), max(ts)) + 1 AS minutos FROM dlk)
            SELECT strftime(top.minuto, '%Y-%m-%d %H:%M') AS minuto_pico_cot, top.n AS post_por_min_pico,
                   top.r201 AS pico_r201, top.r409 AS pico_r409, top.r5xx AS pico_r5xx,
                   round((SELECT sum(n) FROM pm WHERE strftime(minuto, '%m-%d') BETWEEN '02-09' AND '02-13')
                         / (5 * 1440.0), 3) AS promedio_ventana_por_min,
                   round((SELECT sum(n) FROM pm) / (SELECT minutos FROM rango), 4) AS promedio_semestre_por_min,
                   round((SELECT avg(n) FROM pm), 3) AS promedio_minutos_con_post,
                   strftime(hg.hora, '%Y-%m-%d %H:00') AS hora_pico_cot, hg.n AS peticiones_hora_pico_gateway,
                   strftime(ins.minuto, '%Y-%m-%d %H:%M') AS minuto_pico_inscripciones_cot,
                   ins.n AS lineas_inscripciones_por_min_pico
            FROM top, hg, ins"""
        ,
        "picos_top_minutos": f"""
            SELECT strftime(date_trunc('minute', {COT}), '%Y-%m-%d %H:%M') AS minuto_cot, count(*) AS post,
                   count(*) FILTER (WHERE status = 201) AS r201, count(*) FILTER (WHERE status = 409) AS r409,
                   count(*) FILTER (WHERE status >= 500) AS r5xx
            FROM dlk WHERE {POST_INSC} GROUP BY 1 ORDER BY post DESC, minuto_cot LIMIT 10""",
        # c) Mezcla de peticiones
        "mezcla_diaria": f"""
            SELECT {FECHA} AS fecha_cot, service, method, route, count(*) AS peticiones
            FROM dlk GROUP BY ALL ORDER BY 1, 2, 5 DESC""",
        "mezcla_top15": """
            SELECT method, route, count(*) AS peticiones,
                   round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM dlk WHERE service = 'gateway' GROUP BY ALL ORDER BY peticiones DESC, route LIMIT 15""",
        "mezcla_por_epoca": f"""
            SELECT {epoca} AS epoca, method || ' ' || route AS peticion, count(*) AS peticiones,
                   round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY {epoca}), 2) AS pct
            FROM dlk WHERE service = 'gateway' GROUP BY 1, 2 ORDER BY 1, 3 DESC""",
        # d) Calidad en los picos
        "calidad_resumen": f"""
            WITH h AS (SELECT date_trunc('hour', {COT}) AS hora, count(*) AS n FROM dlk
                       WHERE service = 'gateway' GROUP BY 1),
            umbral AS (SELECT quantile_cont(n, 0.99) AS p99 FROM h),
            pico AS (SELECT hora FROM h, umbral WHERE n >= p99),
            d AS (SELECT CASE WHEN date_trunc('hour', {COT}) IN (SELECT hora FROM pico)
                              THEN 'pico' ELSE 'normal' END AS momento, * FROM dlk)
            SELECT service, momento, count(*) AS peticiones,
                   round(quantile_cont(latency_ms, 0.5), 1) AS p50_ms,
                   round(quantile_cont(latency_ms, 0.95), 1) AS p95_ms,
                   round(100.0 * count(*) FILTER (WHERE status = 409) / count(*), 2) AS pct_409,
                   round(100.0 * count(*) FILTER (WHERE status >= 500) / count(*), 2) AS pct_5xx,
                   (SELECT count(*) FROM pico) AS horas_pico, (SELECT round(p99) FROM umbral) AS umbral_por_hora
            FROM d GROUP BY 1, 2 ORDER BY 1, 2 DESC""",
        "calidad_horas_pico": f"""
            WITH h AS (SELECT date_trunc('hour', {COT}) AS hora, count(*) AS n FROM dlk
                       WHERE service = 'gateway' GROUP BY 1)
            SELECT strftime(hora, '%Y-%m-%d %H:00') AS hora_cot, n AS peticiones_gateway FROM h
            WHERE n >= (SELECT quantile_cont(n, 0.99) FROM h) ORDER BY n DESC""",
        "calidad_diaria": f"""
            SELECT {FECHA} AS fecha_cot, service, count(*) AS peticiones,
                   round(quantile_cont(latency_ms, 0.5), 1) AS p50_ms,
                   round(quantile_cont(latency_ms, 0.95), 1) AS p95_ms,
                   round(100.0 * count(*) FILTER (WHERE status = 409) / count(*), 2) AS pct_409,
                   round(100.0 * count(*) FILTER (WHERE status >= 500) / count(*), 2) AS pct_5xx
            FROM dlk GROUP BY ALL ORDER BY 1, 2""",
        # e) Embudo (solo rol ESTUDIANTE): semestre completo y ventana de inscripción
        "embudo": funnel_sql(),
        # Agregados para los hallazgos
        "capacidad_hora": f"""
            WITH m AS (SELECT date_trunc('minute', {COT}) AS minuto,
                              count(*) FILTER (WHERE service = 'inscripciones') AS insc,
                              count(*) FILTER (WHERE {POST_INSC}) AS post
                       FROM dlk WHERE service IN ('inscripciones', 'gateway') GROUP BY 1)
            SELECT CAST(minuto AS DATE) AS fecha_cot, hour(minuto) AS hora_cot,
                   max(insc) AS max_lineas_inscripciones_por_min, max(post) AS max_post_por_min,
                   sum(insc) AS lineas_inscripciones
            FROM m GROUP BY ALL HAVING max(insc) > 0 ORDER BY 1, 2""",
        "cache_diario": f"""
            WITH mat AS (SELECT DISTINCT trace_id FROM dlk WHERE service = 'materias'),
            g AS (SELECT {FECHA} AS fecha_cot, trace_id FROM dlk WHERE {CATALOGO} AND route NOT LIKE '/api/cursos/%')
            SELECT g.fecha_cot, count(*) AS get_catalogo,
                   count(*) FILTER (WHERE mat.trace_id IS NULL) AS hits,
                   count(*) FILTER (WHERE mat.trace_id IS NOT NULL) AS misses
            FROM g LEFT JOIN mat USING (trace_id) GROUP BY 1 ORDER BY 1""",
        "cupos_por_epoca": f"""
            WITH c AS (SELECT {epoca} AS epoca, date_trunc('minute', {COT}) AS minuto FROM dlk
                       WHERE service = 'materias' AND status = 200
                         AND (route LIKE '%/reservar-cupo' OR route LIKE '%/liberar-cupo')),
            dias AS (SELECT {epoca} AS epoca, count(DISTINCT {FECHA}) AS dias FROM dlk GROUP BY 1),
            pm AS (SELECT epoca, minuto, count(*) AS n FROM c GROUP BY 1, 2)
            SELECT dias.epoca, dias.dias, coalesce(sum(pm.n), 0) AS cambios_cupo,
                   coalesce(max(pm.n), 0) AS max_cambios_por_min,
                   round(coalesce(sum(pm.n), 0) / dias.dias, 1) AS cambios_por_dia
            FROM dias LEFT JOIN pm USING (epoca) GROUP BY 1, 2 ORDER BY 1""",
        "epoca_inscripciones": f"""
            WITH d AS (SELECT {epoca} AS epoca, * FROM dlk WHERE service = 'gateway')
            SELECT epoca, count(DISTINCT {FECHA}) AS dias,
                   round(count(*) / count(DISTINCT {FECHA})) AS peticiones_por_dia,
                   count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones' AND status = 201) AS r201,
                   count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones' AND status = 409) AS r409,
                   count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones' AND status >= 500) AS r5xx,
                   count(*) FILTER (WHERE method = 'DELETE' AND route = '/api/inscripciones/:id') AS cancelaciones,
                   count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones/:id/notas' AND status = 201) AS notas,
                   count(*) FILTER (WHERE method = 'POST' AND route = '/api/inscripciones/:id/historial' AND status = 201) AS historial
            FROM d GROUP BY 1 ORDER BY 1""",
        "base_datos": """
            SELECT 'inscripciones creadas (reservar-cupo 200)' AS concepto, count(*) AS filas FROM dlk
              WHERE service = 'materias' AND status = 200 AND route LIKE '%/reservar-cupo'
            UNION ALL SELECT 'notas registradas', count(*) FROM dlk
              WHERE service = 'inscripciones' AND method = 'POST' AND route = '/api/inscripciones/:id/notas' AND status = 201
            UNION ALL SELECT 'historial de estados', count(*) FROM dlk
              WHERE service = 'inscripciones' AND method = 'POST' AND route = '/api/inscripciones/:id/historial' AND status = 201""",
    }


def funnel_sql() -> str:
    def steps(alcance, where):
        return f"""
        login_{alcance} AS (
            SELECT user_hash, min(ts) AS t0 FROM dlk
            WHERE service = 'auth' AND method = 'POST' AND route = '/api/auth/login' AND status = 200
              AND role = 'ESTUDIANTE' AND user_hash IS NOT NULL {where} GROUP BY 1),
        primera_{alcance} AS (
            SELECT d.user_hash, min(d.ts) AS t1 FROM dlk d JOIN login_{alcance} l USING (user_hash)
            WHERE d.service = 'gateway' AND d.method = 'POST' AND d.route = '/api/inscripciones'
              AND d.status = 201 AND d.ts >= l.t0 {where.replace('ts', 'd.ts')} GROUP BY 1),
        consulta_{alcance} AS (
            -- embudo ordenado: consultó el catálogo ANTES de su primera inscripción
            SELECT DISTINCT d.user_hash FROM dlk d JOIN login_{alcance} l USING (user_hash)
            LEFT JOIN primera_{alcance} p USING (user_hash)
            WHERE {CATALOGO.replace('service', 'd.service').replace('method', 'd.method').replace('route', 'd.route')}
              AND d.status < 400 AND d.ts >= l.t0 AND (p.t1 IS NULL OR d.ts < p.t1) {where.replace('ts', 'd.ts')}),
        inscribe_{alcance} AS (
            SELECT user_hash FROM primera_{alcance} JOIN consulta_{alcance} USING (user_hash))"""
    ventana = f"AND strftime(ts - INTERVAL 5 HOUR, '%m-%d') BETWEEN '02-09' AND '02-13'"
    union = []
    for alcance in ("semestre", "ventana"):
        union += [
            f"SELECT '{alcance}' AS alcance, 1 AS paso, 'login 200 (auth)' AS nombre, (SELECT count(*) FROM login_{alcance}) AS usuarios",
            f"SELECT '{alcance}', 2, 'consulta materias o cursos antes de inscribirse', (SELECT count(*) FROM consulta_{alcance})",
            f"SELECT '{alcance}', 3, 'POST /api/inscripciones 201', (SELECT count(*) FROM inscribe_{alcance})",
        ]
    return "WITH " + ",".join([steps("semestre", ""), steps("ventana", ventana)]) + "\n" + \
        "\nUNION ALL ".join(union) + "\nORDER BY 1 DESC, 2"


def to_jsonable(v):
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return int(v)
    return v


def export(root, out_dir) -> dict:
    root, out_dir = Path(root), Path(out_dir)
    con = queries.connect(root)
    if con is None:
        raise SystemExit(f"No hay archivos Parquet en {L.lake_dir(root)}.")
    out_dir.mkdir(parents=True, exist_ok=True)
    epoca = epoca_de(COT)
    summary = {}
    for name, sql in views(epoca).items():
        cur = con.execute(sql)
        headers = [d[0] for d in cur.description]
        rows = [[to_jsonable(v) for v in r] for r in cur.fetchall()]
        queries.export_csv(out_dir, name, headers, rows)
        summary[name] = len(rows)
    # Tamaño del lago por partición (del disco, no de DuckDB)
    parts, total = report.report(root)
    queries.export_csv(out_dir, "lago_particiones", ["fecha_utc", "service", "archivos", "filas", "bytes"],
                       [[p["day"], p["service"], p["files"], p["rows"], p["bytes"]] for p in parts])
    summary["lago_particiones"] = len(parts)

    rango = con.execute(f"""SELECT min(ts), max(ts), CAST(min({COT}) AS TIMESTAMP), CAST(max({COT}) AS TIMESTAMP),
                                   count(*) FROM dlk""").fetchone()
    manifest_path = root / MANIFEST
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else None
    meta = {
        "titulo": "Semestre simulado 2026-1",
        "datos_simulados": True,
        "fuente": {"lago": str(L.lake_dir(root).as_posix()),
                   "formato": "Parquet particionado year=/month=/day=/service= (hive)",
                   "motor": "DuckDB, SET TimeZone='UTC'"},
        "zona_horaria_vistas": "America/Bogota (UTC-5): fechas y horas de las vistas en hora de Colombia",
        "rango": {"desde_utc": rango[0].isoformat(), "hasta_utc": rango[1].isoformat(),
                  "desde_cot": rango[2].isoformat(), "hasta_cot": rango[3].isoformat()},
        "filas_totales": rango[4],
        "lago": {"particiones": len(parts), "archivos": total["files"], "bytes": total["bytes"]},
        "generado_en_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "simulador": manifest or {"nota": f"no se encontró {MANIFEST} en la raíz: semilla desconocida",
                                  "params": json.loads(json.dumps(PARAMS))},
        "supuestos_hallazgos": SUPUESTOS_HALLAZGOS,
        "archivos": {f"{k}.csv": v for k, v in summary.items()},
    }
    (out_dir / "metadata.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return meta


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(
        description="Exporta los agregados del semestre simulado (CSV por vista + metadata.json) "
                    "para el dashboard de analítica (paso 8 de la guía).",
        epilog="Ejemplo: python export_agregados.py --root datalake_sim --out agregados")
    p.add_argument("--root", required=True, help="carpeta raíz del datalake simulado (contiene lake/)")
    p.add_argument("--out", default="agregados", help="carpeta de salida (por defecto agregados/)")
    args = p.parse_args(argv)
    meta = export(args.root, args.out)
    print(f"Agregados escritos en {Path(args.out).resolve()}")
    for name, n in meta["archivos"].items():
        print(f"  {name:<28} {n:>7} filas")
    print(f"  metadata.json  ({meta['filas_totales']} filas del lago, {meta['rango']['desde_cot']} a "
          f"{meta['rango']['hasta_cot']} hora de Colombia)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
