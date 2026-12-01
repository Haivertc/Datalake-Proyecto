#!/usr/bin/env python3
"""Descarga de CloudWatch Logs las líneas que todavía no se procesaron y las deja
como RAW en <root>/raw/, listas para collector.py.

Los módulos corren en ECS con el driver awslogs: lo que imprimen por stdout
("DLK {...}", más el ruido de morgan/Spring) queda en los grupos /ecs/<servicio>.
Este script:

  * descubre los grupos con --prefix (por defecto /ecs/) o usa los --log-group dados;
  * baja solo los eventos posteriores al último punto de control de cada grupo,
    guardado en <root>/cloudwatch_state.json (así no se procesa dos veces lo mismo);
  * filtra por el texto "DLK" (con --todo baja todas las líneas; el colector ignora el ruido);
  * escribe <root>/raw/cw-<grupo>-AAAAMMDD-HH-<corrida>.jsonl por hora del evento (UTC)
    y les pone un mtime viejo para que collector.py no los salte por --min-age-seconds;
  * actualiza el punto de control solo después de escribir.

Credenciales SOLO por variables de entorno: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
AWS_SESSION_TOKEN (opcional) y AWS_REGION. Hace falta el permiso logs:FilterLogEvents
(y logs:DescribeLogGroups para descubrir grupos).

  python fetch_cloudwatch.py --root datalake_nube --dry-run
  python fetch_cloudwatch.py --root datalake_nube
  python fetch_cloudwatch.py --root datalake_nube --log-group /ecs/inscripciones --desde 2026-11-25
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import lakelib as L

STATE = "cloudwatch_state.json"
REQUIRED_ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION")


def logs_client_from_env():
    missing = [k for k in REQUIRED_ENV if not os.environ.get(k)]
    if missing:
        raise SystemExit("Faltan variables de entorno: " + ", ".join(missing)
                         + " (ver python fetch_cloudwatch.py --help)")
    import boto3

    return boto3.session.Session(
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN") or None,
        region_name=os.environ["AWS_REGION"],
    ).client("logs")


def load_state(root) -> dict:
    path = Path(root) / STATE
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def save_state(root, state: dict):
    path = Path(root) / STATE
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def discover_groups(client, prefix: str) -> list[str]:
    groups = []
    for page in client.get_paginator("describe_log_groups").paginate(logGroupNamePrefix=prefix):
        groups += [g["logGroupName"] for g in page.get("logGroups", [])]
    return sorted(groups)


def slug(group: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "-", group).strip("-").lower() or "grupo"


def fetch(root, client, groups: list[str], desde_ms: int | None = None, hasta_ms: int | None = None,
          todo: bool = False, dry_run: bool = False, out=sys.stdout) -> dict:
    """Baja los eventos nuevos de cada grupo. Devuelve {grupo: eventos}."""
    root = Path(root)
    state = load_state(root)
    raw = root / "raw"
    run_id = uuid.uuid4().hex[:8]
    resumen = {}
    for group in groups:
        start = state.get(group, {}).get("siguiente_ms")
        if desde_ms is not None:
            start = max(start or 0, desde_ms)
        kwargs = {"logGroupName": group}
        if start:
            kwargs["startTime"] = int(start)
        if hasta_ms:
            kwargs["endTime"] = int(hasta_ms)
        if not todo:
            kwargs["filterPattern"] = '"DLK"'
        by_hour: dict[str, list[str]] = defaultdict(list)
        last = None
        n = 0
        for page in client.get_paginator("filter_log_events").paginate(**kwargs):
            for ev in page.get("events", []):
                msg = ev.get("message", "").rstrip("\r\n")
                if not msg:
                    continue
                hour = datetime.fromtimestamp(ev["timestamp"] / 1000, tz=timezone.utc).strftime("%Y%m%d-%H")
                by_hour[hour].append(msg)
                last = max(last or 0, ev["timestamp"])
                n += 1
        resumen[group] = n
        desde_txt = datetime.fromtimestamp(start / 1000, tz=timezone.utc).isoformat() if start else "el inicio"
        print(f"  {group}: {n} líneas nuevas (desde {desde_txt})", file=out)
        if dry_run or not n:
            continue
        raw.mkdir(parents=True, exist_ok=True)
        viejo = time.time() - 3600   # el colector no salta archivos "recientes" que ya están completos
        for hour, lines in sorted(by_hour.items()):
            path = raw / f"cw-{slug(group)}-{hour}-{run_id}.jsonl"
            with open(path, "w", encoding="utf-8", newline="\n") as fh:
                fh.write("\n".join(lines) + "\n")
            os.utime(path, (viejo, viejo))
        state[group] = {"siguiente_ms": last + 1,
                        "ultima_descarga_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        save_state(root, state)   # el punto de control avanza solo con los archivos ya escritos
    return resumen


def _ms(texto: str | None) -> int | None:
    if not texto:
        return None
    dt = datetime.fromisoformat(texto.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (escribe en raw/)")
    p.add_argument("--log-group", action="append", help="grupo de logs (repetible); si falta, se descubren con --prefix")
    p.add_argument("--prefix", default="/ecs/", help="prefijo para descubrir grupos (por defecto /ecs/)")
    p.add_argument("--desde", help="no bajar nada anterior a esta fecha/hora ISO (UTC si no trae zona)")
    p.add_argument("--hasta", help="no bajar nada posterior a esta fecha/hora ISO")
    p.add_argument("--todo", action="store_true", help="bajar todas las líneas, no solo las que contienen DLK")
    p.add_argument("--dry-run", action="store_true", help="contar líneas nuevas sin escribir ni mover el punto de control")
    args = p.parse_args(argv)
    client = logs_client_from_env()
    groups = args.log_group or discover_groups(client, args.prefix)
    if not groups:
        print(f"No hay grupos de logs con el prefijo {args.prefix}.")
        return 0
    print(f"Grupos: {', '.join(groups)}" + (" (dry-run)" if args.dry_run else ""))
    resumen = fetch(args.root, client, groups, _ms(args.desde), _ms(args.hasta), args.todo, args.dry_run)
    total = sum(resumen.values())
    print(f"Total: {total} líneas" + ("" if args.dry_run else f" en {Path(args.root) / 'raw'}")
          + ("; ahora: python collector.py --root " + args.root if total and not args.dry_run else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
