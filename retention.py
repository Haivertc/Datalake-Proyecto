#!/usr/bin/env python3
"""Retención local: borra las carpetas year=/month=/day= más viejas que N días.

Misma interfaz que el retention.py del starter del profesor: por defecto SOLO
SIMULA y muestra qué borraría; con --apply borra de verdad. Solo toca <root>/lake
(raw/ y processed/ se vacían en el colector; quarantine/ se purga con
collector.py --purge-quarantine-days).

En el bucket, la retención real se configura con una regla de ciclo de vida de la
nube (por ejemplo, borrar a los 30 días los datos reales y conservar el prefijo
simulado/ hasta la sustentación), como indica la guía.

  python retention.py --root datalake --days 1 --today 2026-11-18          # simula
  python retention.py --root datalake --days 30 --apply                    # borra
"""
from __future__ import annotations

import argparse
import shutil
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import lakelib as L


def day_dirs(root) -> list[tuple[date, Path]]:
    out = []
    for d in sorted(L.lake_dir(root).glob("year=*/month=*/day=*")):
        if not d.is_dir():
            continue
        try:
            y = int(d.parent.parent.name.split("=", 1)[1])
            m = int(d.parent.name.split("=", 1)[1])
            dd = int(d.name.split("=", 1)[1])
        except (IndexError, ValueError):
            continue
        out.append((date(y, m, dd), d))
    return out


def retention(root, days: int, today: date, apply: bool = False, out=sys.stdout) -> list[Path]:
    """Carpetas de día anteriores a today - days. Con apply=True las borra (y las de mes
    y año que queden vacías)."""
    limit = today - timedelta(days=days)
    viejas = [d for day, d in day_dirs(root) if day < limit]
    for d in viejas:
        print(("BORRA " if apply else "borraría ") + d.as_posix(), file=out)
        if apply:
            shutil.rmtree(d)
            for parent in (d.parent, d.parent.parent):   # month=, year=
                if parent.is_dir() and not any(parent.iterdir()):
                    parent.rmdir()
    print(f"{len(viejas)} carpetas fuera de retención (antes de {limit:%Y-%m-%d}).", file=out)
    if not apply:
        print("Simulación: use --apply para borrar de verdad.", file=out)
    return viejas


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", default="datalake", help="carpeta raíz del datalake (por defecto datalake)")
    p.add_argument("--days", type=int, default=30, help="días que se conservan (por defecto 30)")
    p.add_argument("--today", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                   help="fecha de referencia AAAA-MM-DD (por defecto hoy UTC)")
    p.add_argument("--apply", action="store_true", help="borrar de verdad (sin esto solo simula)")
    args = p.parse_args(argv)
    retention(args.root, args.days, date.fromisoformat(args.today), args.apply)
    return 0


if __name__ == "__main__":
    sys.exit(main())
