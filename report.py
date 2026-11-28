#!/usr/bin/env python3
"""Reporte del lago: por partición y en total, número de archivos, filas, tamaño
total y tamaño medio por archivo. Las filas salen de los metadatos Parquet (no
se leen los datos)."""
from __future__ import annotations

import argparse
import sys

import pyarrow.parquet as pq

import lakelib as L


def report(root) -> tuple[list[dict], dict]:
    rows = []
    for part, day, service in L.iter_partitions(root):
        files = L.parquet_files(part)
        if not files:
            continue
        size = sum(f.stat().st_size for f in files)
        nrows = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
        rows.append({"day": day.isoformat(), "service": service, "files": len(files),
                     "rows": nrows, "bytes": size, "avg": size / len(files)})
    nfiles = sum(r["files"] for r in rows)
    total = {"files": nfiles, "rows": sum(r["rows"] for r in rows),
             "bytes": sum(r["bytes"] for r in rows)}
    total["avg"] = total["bytes"] / nfiles if nfiles else 0
    return rows, total


def main(argv=None) -> int:
    L.utf8_console()
    p = argparse.ArgumentParser(
        description="Archivos, filas, tamaño total y tamaño medio por archivo de cada "
                    "partición de <root>/lake y del total.",
        epilog="Ejemplo: python report.py --root datalake",
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (contiene lake/)")
    args = p.parse_args(argv)
    rows, total = report(args.root)
    if not rows:
        print("El lago está vacío.")
        return 0
    L.print_table(
        ["partición (día)", "service", "archivos", "filas", "tamaño", "medio/archivo"],
        [[r["day"], r["service"], r["files"], r["rows"], L.human_size(r["bytes"]),
          L.human_size(r["avg"])] for r in rows]
        + [["TOTAL", f"{len(rows)} particiones", total["files"], total["rows"],
            L.human_size(total["bytes"]), L.human_size(total["avg"])]],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
