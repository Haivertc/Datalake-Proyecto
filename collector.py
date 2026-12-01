#!/usr/bin/env python3
"""Colector del datalake: RAW (.jsonl / .jsonl.gz) -> Parquet particionado.

Lee <root>/raw/*.jsonl y *.jsonl.gz, valida cada línea DLK (con o sin el prefijo
"DLK "), la limpia según redaction_policy.json, seudonimiza user_id y escribe
<root>/lake/year=AAAA/month=MM/day=DD/service=<svc>/part-<uuid>.parquet.
Las líneas inválidas van a <root>/quarantine/ con el motivo.

Cada RAW se procesa por separado y sus Parquet se llaman
part-<hash(nombre, tamaño del RAW)>-<bloque>.parquet: si el colector se
interrumpe entre escribir y borrar el RAW, la siguiente corrida reescribe los
mismos archivos en lugar de duplicar filas.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import lakelib as L

DEFAULT_CHUNK = 50_000


def _open_text(path: Path):
    if path.name.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return open(path, "r", encoding="utf-8", errors="replace")


def raw_files(root) -> list[Path]:
    raw = Path(root) / "raw"
    if not raw.is_dir():
        return []
    files = [p for p in raw.iterdir() if p.is_file()
             and (p.name.endswith(".jsonl") or p.name.endswith(".jsonl.gz"))]
    return sorted(files)


def transform(rec: dict, policy: L.Policy, salt: str) -> dict:
    """Registro validado -> fila del esquema Parquet (sin service: va en la partición)."""
    route = L.normalize_route(rec["path"])
    kind, body = policy.clean_body(rec["method"], route, rec.get("request_body"))
    est, cur = L.extract_ids(rec["path"], rec.get("query"), rec.get("request_body"))
    ts: datetime = rec["ts"]
    return {
        "ts": ts.replace(microsecond=(ts.microsecond // 1000) * 1000),
        "instance": rec["instance"],
        "trace_id": rec["trace_id"],
        "method": rec["method"],
        "path": rec["path"],
        "route": route,
        "query": policy.clean_query(rec.get("query")),
        "status": rec["status"],
        "latency_ms": rec["latency_ms"],
        "user_hash": L.user_hash(rec.get("user_id"), salt),
        "role": rec.get("role"),
        "idempotency_key": rec.get("idempotency_key"),
        "error_type": rec.get("error_type"),
        "body_kind": kind,
        "request_body": body,
        "estudiante_id": est,
        "curso_id": cur,
    }


def rows_to_table(rows: list[dict]) -> pa.Table:
    rows = sorted(rows, key=lambda r: (r["ts"], r["trace_id"]))
    cols = {name: [r[name] for r in rows] for name in L.COLUMNS}
    return pa.Table.from_pydict(cols, schema=L.SCHEMA)


def raw_id(path: Path) -> str:
    """Identidad del RAW: hash corto de su nombre y tamaño. Los Parquet y la
    cuarentena que salen de él llevan este id, así que reprocesar el mismo RAW
    (p. ej. tras una interrupción) sobrescribe en vez de duplicar."""
    st = path.stat()
    return hashlib.sha256(f"{path.name}:{st.st_size}".encode()).hexdigest()[:12]


def part_name(rid: str, block: int) -> str:
    return f"part-{rid}-{block:04d}.parquet"


class Collector:
    def __init__(self, root, chunk_rows=DEFAULT_CHUNK, keep_processed=False,
                 min_age_seconds=120, policy: L.Policy | None = None, now: float | None = None,
                 purge_quarantine_days: float = 7):
        self.root = Path(root)
        self.chunk_rows = max(1, int(chunk_rows))
        self.keep_processed = keep_processed
        self.min_age = min_age_seconds
        self.policy = policy or L.Policy.load()
        self.salt = L.get_salt()
        self.now = now if now is not None else time.time()
        self.purge_days = purge_quarantine_days
        self.stats = {
            "archivos_leidos": 0, "archivos_recientes_omitidos": 0, "lineas_validas": 0,
            "lineas_invalidas": 0, "options_descartadas": 0, "lineas_ruido": 0,
            "archivos_escritos": 0, "filas_escritas": 0, "archivos_cuarentena": 0,
            "cuarentena_purgada": 0,
        }

    # -- cuarentena --------------------------------------------------------
    def purge_quarantine(self) -> int:
        """Borra los archivos de quarantine/ modificados hace más de N días (N <= 0: no purga)."""
        qdir = self.root / "quarantine"
        if self.purge_days is None or self.purge_days <= 0 or not qdir.is_dir():
            return 0
        limit = self.now - self.purge_days * 86400
        n = 0
        for f in qdir.glob("*.jsonl"):
            if f.is_file() and f.stat().st_mtime < limit:
                f.unlink()
                n += 1
        return n

    def _write_quarantine(self, src: Path, rid: str, entries: list[dict]):
        qdir = self.root / "quarantine"
        qdir.mkdir(parents=True, exist_ok=True)
        stem = src.name.removesuffix(".gz").removesuffix(".jsonl")
        out = qdir / f"{stem}-{rid}.jsonl"
        tmp = qdir / f".tmp-{uuid.uuid4().hex}"
        with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
            for q in entries:
                fh.write(json.dumps(q, ensure_ascii=False) + "\n")
        os.replace(tmp, out)
        self.stats["archivos_cuarentena"] += 1

    # -- una línea -----------------------------------------------------------
    def _parse_line(self, src: Path, n: int, line: str, buffers, rejected):
        payload, prefixed = L.split_line(line)
        if payload is None:
            self.stats["lineas_ruido"] += 1
            return
        try:
            obj = json.loads(payload)
        except json.JSONDecodeError as exc:
            self._reject(rejected, src, n, line, f"JSON inválido: {exc.msg} (col {exc.colno})")
            return
        if not prefixed and not L.looks_like_dlk(obj):
            self.stats["lineas_ruido"] += 1  # JSON de otro logger
            return
        try:
            rec = L.validate(obj)
        except L.InvalidLine as exc:
            self._reject(rejected, src, n, line, str(exc))
            return
        if rec["method"] == "OPTIONS":
            self.stats["options_descartadas"] += 1
            return
        buffers[(rec["ts"].date(), rec["service"])].append(transform(rec, self.policy, self.salt))
        self.stats["lineas_validas"] += 1

    def _reject(self, rejected, src: Path, n: int, line: str, reason: str):
        self.stats["lineas_invalidas"] += 1
        rejected.append({"source_file": src.name, "line_no": n, "reason": reason,
                         "line": L.scrub_line(line.rstrip("\r\n"))})   # limpia y <= 2000 caracteres

    # -- un archivo RAW ------------------------------------------------------
    def _write_blocks(self, rid: str, key, rows: list[dict]):
        day, service = key
        part = L.partition_dir(self.root, day, service)
        part.mkdir(parents=True, exist_ok=True)
        rows.sort(key=lambda r: (r["ts"], r["trace_id"]))
        for block, i in enumerate(range(0, len(rows), self.chunk_rows)):
            chunk = rows[i:i + self.chunk_rows]
            tmp = part / f".tmp-{uuid.uuid4().hex}.parquet"
            try:
                pq.write_table(rows_to_table(chunk), tmp, compression="zstd")
                os.replace(tmp, part / part_name(rid, block))   # sobrescribe si ya existía
            finally:
                tmp.unlink(missing_ok=True)
            self.stats["archivos_escritos"] += 1
            self.stats["filas_escritas"] += len(chunk)

    def _dispose(self, f: Path):
        """El RAW se borra (o se mueve a processed/) solo cuando sus Parquet ya están escritos."""
        if self.keep_processed:
            pdir = self.root / "processed"
            pdir.mkdir(parents=True, exist_ok=True)
            os.replace(f, pdir / f.name)
        else:
            f.unlink()

    def process_file(self, f: Path):
        rid = raw_id(f)
        buffers: dict[tuple, list] = defaultdict(list)
        rejected: list[dict] = []
        with _open_text(f) as fh:
            for n, line in enumerate(fh, 1):
                self._parse_line(f, n, line, buffers, rejected)
        for key in sorted(buffers):
            self._write_blocks(rid, key, buffers[key])
        if rejected:
            self._write_quarantine(f, rid, rejected)
        self.stats["archivos_leidos"] += 1
        self._dispose(f)

    def run(self) -> dict:
        self.stats["cuarentena_purgada"] = self.purge_quarantine()
        for f in raw_files(self.root):
            if self.now - f.stat().st_mtime < self.min_age:
                self.stats["archivos_recientes_omitidos"] += 1
                continue
            self.process_file(f)
        return self.stats


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Recolecta las líneas DLK de <root>/raw (*.jsonl, *.jsonl.gz) y las "
                    "escribe como Parquet particionado en <root>/lake/year=/month=/day=/service=/.",
        epilog="Variables de entorno: DLK_HASH_SALT (sal del hash de user_id; si falta se "
               "avisa y se usa un valor fijo de desarrollo).\n"
               "Ejemplo: python collector.py --root datalake --chunk-rows 300 --keep-processed",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (contiene raw/)")
    p.add_argument("--chunk-rows", type=int, default=DEFAULT_CHUNK,
                   help="máximo de filas por archivo part-*.parquet; cada RAW se parte en bloques "
                        f"de hasta N filas por partición (por defecto {DEFAULT_CHUNK})")
    p.add_argument("--keep-processed", action="store_true",
                   help="mover el RAW procesado a <root>/processed/ en lugar de borrarlo")
    p.add_argument("--min-age-seconds", type=int, default=120,
                   help="no procesar archivos modificados hace menos de N segundos "
                        "(se siguen escribiendo); por defecto 120")
    p.add_argument("--purge-quarantine-days", type=float, default=7, metavar="N",
                   help="borrar los archivos de quarantine/ con más de N días (por defecto 7; "
                        "0 desactiva la purga)")
    p.add_argument("--policy", default=str(L.DEFAULT_POLICY),
                   help="ruta de la política de redacción (por defecto redaction_policy.json)")
    return p


def main(argv=None) -> int:
    L.utf8_console()
    args = build_parser().parse_args(argv)
    if not (Path(args.root) / "raw").is_dir():
        print(f"No existe {Path(args.root) / 'raw'}: nada que recolectar.")
    stats = Collector(args.root, args.chunk_rows, args.keep_processed, args.min_age_seconds,
                      L.Policy.load(args.policy),
                      purge_quarantine_days=args.purge_quarantine_days).run()
    print("Resumen del colector")
    labels = [
        ("archivos_leidos", "Archivos RAW leídos"),
        ("archivos_recientes_omitidos", "Archivos omitidos (modificados hace < min-age)"),
        ("lineas_validas", "Líneas válidas"),
        ("lineas_invalidas", "Líneas inválidas (a cuarentena)"),
        ("options_descartadas", "OPTIONS (preflight) descartadas"),
        ("lineas_ruido", "Líneas que no son DLK (ignoradas)"),
        ("archivos_escritos", "Archivos Parquet escritos"),
        ("filas_escritas", "Filas escritas"),
        ("archivos_cuarentena", "Archivos de cuarentena escritos"),
        ("cuarentena_purgada", "Archivos de cuarentena purgados (> N días)"),
    ]
    for k, label in labels:
        print(f"  {label:<48} {stats[k]}")
    destino = "movido a processed/" if args.keep_processed else "eliminado"
    print(f"  RAW procesado: {destino}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
