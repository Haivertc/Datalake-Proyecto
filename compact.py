#!/usr/bin/env python3
"""Compactación del lago: en cada partición de un día ANTERIOR a --today con más
de un archivo, une todo en un único part-compact-<hash>.parquet ordenado por ts
y borra los archivos pequeños.

Idempotente: una partición con un solo archivo no se toca, así que correrlo dos
veces seguidas no cambia nada. Si llegan datos tardíos a un día ya compactado,
la siguiente corrida une el compactado anterior con los nuevos.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sys
import uuid
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import lakelib as L


def compact_name(files) -> str:
    h = hashlib.sha256()
    for f in sorted(files, key=lambda p: p.name):
        h.update(f"{f.name}:{f.stat().st_size}\n".encode())
    return f"part-compact-{h.hexdigest()[:12]}.parquet"


def compact_partition(partition, files) -> str:
    tables = [pq.read_table(f).select(L.COLUMNS).cast(L.SCHEMA) for f in files]
    table = pa.concat_tables(tables)
    order = pc.sort_indices(table, sort_keys=[("ts", "ascending"), ("trace_id", "ascending")])
    table = table.take(order)
    name = compact_name(files)
    final = partition / name
    tmp = partition / f".tmp-{uuid.uuid4().hex}.parquet"
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, final)
    for f in files:
        if f != final:
            f.unlink(missing_ok=True)
    return name


def compact(root, today: date | None = None, out=sys.stdout) -> dict:
    today = today or datetime.now(timezone.utc).date()
    stats = {"particiones_revisadas": 0, "particiones_compactadas": 0,
             "archivos_unidos": 0, "omitidas_dia_actual_o_futuro": 0}
    for part, day, service in L.iter_partitions(root):
        stats["particiones_revisadas"] += 1
        if day >= today:
            stats["omitidas_dia_actual_o_futuro"] += 1
            continue
        files = L.parquet_files(part)
        if len(files) <= 1:
            continue
        name = compact_partition(part, files)
        stats["particiones_compactadas"] += 1
        stats["archivos_unidos"] += len(files)
        print(f"  {day} service={service}: {len(files)} archivos -> {name}", file=out)
    return stats


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(
        description="Une los part-*.parquet de cada partición de días anteriores a --today "
                    "en un único part-compact-<hash>.parquet ordenado por ts (idempotente).",
        epilog="Ejemplo: python compact.py --root datalake --today 2026-11-19",
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (contiene lake/)")
    p.add_argument("--today", type=date.fromisoformat, default=None,
                   help="fecha AAAA-MM-DD; se compactan los días anteriores (por defecto hoy UTC)")
    args = p.parse_args(argv)
    print("Compactación")
    stats = compact(args.root, args.today)
    labels = {"particiones_revisadas": "Particiones revisadas",
              "particiones_compactadas": "Particiones compactadas",
              "archivos_unidos": "Archivos unidos",
              "omitidas_dia_actual_o_futuro": "Omitidas (día de --today o posterior)"}
    for k, v in stats.items():
        print(f"  {labels[k]}: {v}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
