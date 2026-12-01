#!/usr/bin/env python3
"""Consultas analíticas con DuckDB sobre <root>/lake (hive_partitioning, UTC).

  q1 rutas más usadas en el gateway (peticiones, p50 y p95 de latencia)
  q2 códigos de estado y error_type por ruta (todos los servicios)
  q3 embudo: login 200 -> consulta materias/cursos (antes de inscribirse) -> POST /api/inscripciones 201
  q4 latencia p50/p95 y tasa de errores por servicio
  q5 peticiones por hora del día (UTC)
  q6 ranking de error_type
  q7 último cupo: por cursoId y minuto, 201 frente a 409 CupoAgotado (gateway)
  q8 idempotencia: claves con más de una inscripción creada (esperado: 0; las réplicas no cuentan)
  q9 verificación de privacidad (resultado esperado: 0)
  q10 Idempotency-Key repetidas y la secuencia de sus resultados (detalle)
"""
from __future__ import annotations

import argparse
import csv
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb

import lakelib as L

SENSITIVE_WORDS = "password|clave|token|authorization|correo|email|telefono|documento"

QUERIES: dict[str, tuple[str, str]] = {
    "q1": ("Rutas más usadas (gateway)", """
        SELECT method, route, count(*) AS peticiones,
               round(quantile_cont(latency_ms, 0.5), 1)  AS p50_ms,
               round(quantile_cont(latency_ms, 0.95), 1) AS p95_ms
        FROM dlk WHERE service = 'gateway'
        GROUP BY method, route
        ORDER BY peticiones DESC, method, route
        LIMIT 20"""),
    "q2": ("Códigos de estado y error_type por ruta", """
        SELECT service, method, route, status, coalesce(error_type, '-') AS error_type,
               count(*) AS peticiones
        FROM dlk
        GROUP BY ALL
        ORDER BY service, method, route, peticiones DESC, status"""),
    "q3": ("Embudo de inscripción (usuarios distintos por user_hash)", """
        WITH login AS (
            SELECT user_hash, min(ts) AS t0 FROM dlk
            WHERE method = 'POST' AND route = '/api/auth/login' AND status = 200
              AND user_hash IS NOT NULL
            GROUP BY user_hash),
        primera AS (
            SELECT d.user_hash, min(d.ts) AS t1 FROM dlk d JOIN login l USING (user_hash)
            WHERE d.service = 'gateway' AND d.method = 'POST' AND d.route = '/api/inscripciones'
              AND d.status = 201 AND d.ts >= l.t0 GROUP BY 1),
        consulta AS (
            -- embudo ordenado: consultó el catálogo antes de su primera inscripción
            SELECT DISTINCT d.user_hash FROM dlk d JOIN login l USING (user_hash)
            LEFT JOIN primera p USING (user_hash)
            WHERE d.service = 'gateway' AND d.method = 'GET' AND d.status < 400 AND d.ts >= l.t0
              AND (p.t1 IS NULL OR d.ts < p.t1)
              AND (d.route LIKE '/api/materias%' OR d.route LIKE '/api/cursos%')),
        inscribe AS (SELECT user_hash FROM primera JOIN consulta USING (user_hash)),
        pasos AS (
            SELECT 1 AS n, '1. login 200' AS paso, (SELECT count(*) FROM login) AS usuarios
            UNION ALL SELECT 2, '2. consulta materias o cursos antes de inscribirse', (SELECT count(*) FROM consulta)
            UNION ALL SELECT 3, '3. POST /api/inscripciones 201', (SELECT count(*) FROM inscribe))
        SELECT paso, usuarios,
               round(100.0 * usuarios / nullif(lag(usuarios) OVER (ORDER BY n), 0), 1) AS pct_paso_anterior,
               round(100.0 * usuarios / nullif(first_value(usuarios) OVER (ORDER BY n), 0), 1) AS pct_del_login
        FROM pasos ORDER BY n"""),
    "q4": ("Latencia y errores por servicio", """
        SELECT service, count(*) AS peticiones,
               round(quantile_cont(latency_ms, 0.5), 1)  AS p50_ms,
               round(quantile_cont(latency_ms, 0.95), 1) AS p95_ms,
               round(100.0 * count(*) FILTER (WHERE status BETWEEN 400 AND 499) / count(*), 2) AS pct_4xx,
               round(100.0 * count(*) FILTER (WHERE status >= 500) / count(*), 2) AS pct_5xx
        FROM dlk GROUP BY service ORDER BY peticiones DESC"""),
    "q5": ("Peticiones por hora del día (UTC)", """
        SELECT hour(ts) AS hora_utc,
               count(*) FILTER (WHERE service = 'gateway') AS peticiones_gateway,
               count(*) AS lineas_todos_los_servicios
        FROM dlk GROUP BY 1 ORDER BY 1"""),
    "q6": ("Ranking de error_type", """
        SELECT error_type, count(*) AS total,
               count(*) FILTER (WHERE service = 'gateway') AS en_gateway,
               string_agg(DISTINCT service, ',' ORDER BY service) AS servicios
        FROM dlk WHERE error_type IS NOT NULL
        GROUP BY error_type ORDER BY total DESC, error_type"""),
    "q7": ("Último cupo: POST /api/inscripciones en el gateway por cursoId y minuto", """
        SELECT json_extract_string(request_body, '$.cursoId') AS curso_id,
               strftime(date_trunc('minute', ts), '%Y-%m-%d %H:%M') AS minuto_utc,
               count(*) FILTER (WHERE status = 201) AS inscritas_201,
               count(*) FILTER (WHERE status = 409 AND error_type = 'CupoAgotado') AS cupo_agotado_409
        FROM dlk
        WHERE service = 'gateway' AND method = 'POST' AND route = '/api/inscripciones'
        GROUP BY 1, 2
        HAVING cupo_agotado_409 > 0
        ORDER BY minuto_utc, curso_id
        LIMIT 40"""),
    "q8": ("Idempotencia: claves con más de una inscripción creada (esperado: 0)", """
        -- Una creación real reserva cupo en Materias dentro de la MISMA traza; la réplica
        -- idempotente devuelve 201 sin llamar a Materias (o trae error_type IdempotentReplay).
        WITH ins AS (
            SELECT trace_id, idempotency_key, error_type FROM dlk
            WHERE service = 'inscripciones' AND method = 'POST' AND route = '/api/inscripciones'
              AND status = 201 AND idempotency_key IS NOT NULL),
        reserva AS (
            SELECT DISTINCT trace_id FROM dlk
            WHERE service = 'materias' AND method = 'POST' AND route LIKE '%/reservar-cupo' AND status = 200),
        k AS (
            SELECT idempotency_key, count(*) AS respuestas_201,
                   count(*) FILTER (WHERE trace_id IN (SELECT trace_id FROM reserva)
                                      AND coalesce(error_type, '') <> 'IdempotentReplay') AS creadas
            FROM ins GROUP BY 1)
        SELECT 'claves con más de una inscripción creada' AS verificacion,
               count(*) FILTER (WHERE creadas > 1) AS filas FROM k
        UNION ALL
        SELECT 'claves con 201 repetido solo por réplicas idempotentes (informativo)',
               count(*) FILTER (WHERE respuestas_201 > 1 AND creadas <= 1) FROM k
        UNION ALL
        SELECT 'respuestas 201 que son réplicas (sin reservar cupo; informativo)',
               coalesce(sum(respuestas_201 - creadas), 0) FROM k"""),
    "q9": ("Verificación de privacidad (esperado: 0)", f"""
        SELECT 'request_body con {SENSITIVE_WORDS.replace('|', '/')} o @' AS verificacion,
               count(*) AS filas
        FROM dlk
        WHERE regexp_matches(lower(coalesce(request_body, '')), '{SENSITIVE_WORDS}')
           OR contains(coalesce(request_body, ''), '@')
        UNION ALL
        SELECT 'query con valor sensible sin redactar o @', count(*)
        FROM dlk
        WHERE regexp_matches(lower(coalesce(query, '')), '(^|&)[a-z_]*({SENSITIVE_WORDS}|nombre|apellido|direccion|ciudad)[a-z_]*=[^&<]')
           OR contains(coalesce(query, ''), '@')
        UNION ALL
        SELECT 'columna user_id en el lago', count(*)
        FROM (DESCRIBE SELECT * FROM dlk) WHERE lower(column_name) = 'user_id'"""),
    "q10": ("Idempotency-Key repetidas y sus resultados (gateway)", """
        SELECT idempotency_key, count(*) AS veces,
               string_agg(CAST(status AS VARCHAR), ' -> ' ORDER BY ts) AS estados,
               string_agg(coalesce(error_type, '-'), ' -> ' ORDER BY ts) AS error_types,
               count(DISTINCT user_hash) AS usuarios,
               strftime(min(ts), '%Y-%m-%d %H:%M:%S') AS primero_utc
        FROM dlk WHERE service = 'gateway' AND idempotency_key IS NOT NULL
        GROUP BY idempotency_key HAVING count(*) > 1
        ORDER BY veces DESC, primero_utc"""),
}

TRACE_SQL = """
    SELECT strftime(ts, '%Y-%m-%d %H:%M:%S.%g') AS ts_utc, service, method, route, status,
           latency_ms, coalesce(error_type, '-') AS error_type
    FROM dlk WHERE trace_id = ? ORDER BY ts, service"""


def _sql_path(p: Path) -> str:
    return p.resolve().as_posix().replace("'", "''")


def connect(root, desde: date | None = None, hasta: date | None = None):
    """Conexión con la vista dlk sobre el lago; None si el lago no tiene archivos."""
    lake = L.lake_dir(root)
    if not lake.is_dir() or not any(lake.glob("year=*/month=*/day=*/service=*/*.parquet")):
        return None
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    where = []
    if desde:
        where.append(f"ts >= TIMESTAMPTZ '{desde.isoformat()} 00:00:00+00'")
        where.append(f"make_date(CAST(year AS INT), CAST(month AS INT), CAST(day AS INT)) >= DATE '{desde}'")
    if hasta:
        fin = hasta + timedelta(days=1)
        where.append(f"ts < TIMESTAMPTZ '{fin.isoformat()} 00:00:00+00'")
        where.append(f"make_date(CAST(year AS INT), CAST(month AS INT), CAST(day AS INT)) <= DATE '{hasta}'")
    con.execute(
        "CREATE VIEW dlk AS SELECT * FROM read_parquet("
        f"'{_sql_path(lake)}/year=*/month=*/day=*/service=*/*.parquet', "
        "hive_partitioning = true, union_by_name = true)"
        + (" WHERE " + " AND ".join(where) if where else "")
    )
    return con


def run_query(con, name: str):
    _title, sql = QUERIES[name]
    cur = con.execute(sql)
    return [d[0] for d in cur.description], cur.fetchall()


def run_trace(con, trace_id: str):
    cur = con.execute(TRACE_SQL, [trace_id])
    return [d[0] for d in cur.description], cur.fetchall()


def export_csv(directory, name, headers, rows):
    d = Path(directory)
    d.mkdir(parents=True, exist_ok=True)
    with open(d / f"{name}.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        w.writerows(rows)


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(
        description="Consultas DuckDB sobre <root>/lake (hive_partitioning=true, TimeZone UTC).",
        epilog=__doc__.split("\n", 2)[2] + "\nEjemplos:\n"
               "  python queries.py --root datalake\n"
               "  python queries.py --root datalake --only q7 --desde 2026-11-16 --hasta 2026-11-16\n"
               "  python queries.py --root datalake --trace 1a2b3c4d5e6f7a8b\n"
               "  python queries.py --root datalake --export export/",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (contiene lake/)")
    p.add_argument("--only", choices=sorted(QUERIES), help="ejecutar solo esta consulta")
    p.add_argument("--trace", metavar="ID", help="todas las líneas de ese trace_id ordenadas por ts")
    p.add_argument("--export", metavar="DIR", help="escribir cada resultado como CSV en DIR")
    p.add_argument("--desde", type=date.fromisoformat, help="fecha inicial AAAA-MM-DD (inclusive, UTC)")
    p.add_argument("--hasta", type=date.fromisoformat, help="fecha final AAAA-MM-DD (inclusive, UTC)")
    args = p.parse_args(argv)

    con = connect(args.root, args.desde, args.hasta)
    if con is None:
        print(f"No hay archivos Parquet en {L.lake_dir(args.root)}.")
        return 0

    status = 0
    if args.trace:
        headers, rows = run_trace(con, args.trace)
        print(f"== Traza {args.trace} ({len(rows)} líneas)")
        if rows:
            L.print_table(headers, rows)
        else:
            print("  (no hay líneas con ese trace_id)")
        if args.export:
            export_csv(args.export, f"trace-{args.trace}", headers, rows)
        return 0

    for name in ([args.only] if args.only else list(QUERIES)):
        headers, rows = run_query(con, name)
        print(f"\n== {name}: {QUERIES[name][0]}")
        L.print_table(headers, rows) if rows else print("  (sin filas)")
        if name == "q8":
            dup = rows[0][1]
            if dup == 0:
                print("q8 OK: ninguna Idempotency-Key creó más de una inscripción (resultado esperado: 0). "
                      "Las réplicas se reconocen porque no reservan cupo en Materias en su traza.")
            else:
                print(f"q8 FALLA: {dup} claves crearon más de una inscripción (resultado esperado: 0).")
                status = 1
        if name == "q9":
            total = sum(r[1] for r in rows)
            if total == 0:
                print("q9 OK: todas las verificaciones dan 0 (resultado esperado: 0). "
                      "No hay datos sensibles ni columna user_id en el lago.")
            else:
                print(f"q9 FALLA: {total} hallazgos (resultado esperado: 0). Revisar la política.")
                status = 1
        if args.export:
            export_csv(args.export, name, headers, rows)
    if args.export:
        print(f"\nCSV escritos en {Path(args.export).resolve()}")
    return status


if __name__ == "__main__":
    sys.exit(main())
