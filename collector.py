#!/usr/bin/env python3
"""Colector del datalake: RAW (.jsonl / .jsonl.gz) -> Parquet particionado.

Lee <root>/raw/*.jsonl y *.jsonl.gz, valida cada línea DLK (con o sin el prefijo
"DLK "), la limpia según redaction_policy.json, seudonimiza user_id y escribe
<root>/lake/year=AAAA/month=MM/day=DD/service=<svc>/part-<uuid>.parquet.
Las líneas inválidas van a <root>/quarantine/ con el motivo.
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import shutil
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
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
    }


def rows_to_table(rows: list[dict]) -> pa.Table:
    rows = sorted(rows, key=lambda r: (r["ts"], r["trace_id"]))
    cols = {name: [r[name] for r in rows] for name in L.COLUMNS}
    return pa.Table.from_pydict(cols, schema=L.SCHEMA)


class Collector:
    def __init__(self, root, chunk_rows=DEFAULT_CHUNK, keep_processed=False,
                 min_age_seconds=120, policy: L.Policy | None = None, now: float | None = None):
        self.root = Path(root)
        self.chunk_rows = max(1, int(chunk_rows))
        self.keep_processed = keep_processed
        self.min_age = min_age_seconds
        self.policy = policy or L.Policy.load()
        self.salt = L.get_salt()
        self.now = now if now is not None else time.time()
        self.buffers: dict[tuple, list] = defaultdict(list)
        self.pending: list[tuple[Path, Path]] = []  # (tmp, final)
        self.quarantine: list[dict] = []
        self.stats = {
            "archivos_leidos": 0, "archivos_recientes_omitidos": 0, "lineas_validas": 0,
            "lineas_invalidas": 0, "options_descartadas": 0, "lineas_ruido": 0,
            "archivos_escritos": 0, "filas_escritas": 0,
        }

    # -- escritura -------------------------------------------------------
    def _flush(self, key):
        rows = self.buffers.pop(key, [])
        if not rows:
            return
        day, service = key
        part = L.partition_dir(self.root, day, service)
        part.mkdir(parents=True, exist_ok=True)
        final = part / L.new_part_name()
        tmp = part / f".tmp-{uuid.uuid4().hex}.parquet"
        pq.write_table(rows_to_table(rows), tmp, compression="zstd")
        self.pending.append((tmp, final))
        self.stats["filas_escritas"] += len(rows)

    def _commit(self):
        for tmp, final in self.pending:
            os.replace(tmp, final)
        self.stats["archivos_escritos"] = len(self.pending)
        self.pending = []

    def _rollback(self):
        for tmp, _ in self.pending:
            tmp.unlink(missing_ok=True)
        self.pending = []

    def _write_quarantine(self):
        if not self.quarantine:
            return None
        qdir = self.root / "quarantine"
        qdir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        out = qdir / f"quarantine-{stamp}-{uuid.uuid4().hex[:8]}.jsonl"
        with open(out, "w", encoding="utf-8") as fh:
            for q in self.quarantine:
                fh.write(json.dumps(q, ensure_ascii=False) + "\n")
        return out

    # -- lectura ---------------------------------------------------------
    def _process_line(self, src: Path, n: int, line: str):
        payload, prefixed = L.split_line(line)
        if payload is None:
            self.stats["lineas_ruido"] += 1
            return
        try:
            obj = json.loads(payload)
        except json.JSONDecodeError as exc:
            self._reject(src, n, line, f"JSON inválido: {exc.msg} (col {exc.colno})")
            return
        if not prefixed and not L.looks_like_dlk(obj):
            self.stats["lineas_ruido"] += 1  # JSON de otro logger
            return
        try:
            rec = L.validate(obj)
        except L.InvalidLine as exc:
            self._reject(src, n, line, str(exc))
            return
        if rec["method"] == "OPTIONS":
            self.stats["options_descartadas"] += 1
            return
        row = transform(rec, self.policy, self.salt)
        key = (rec["ts"].date(), rec["service"])
        self.buffers[key].append(row)
        self.stats["lineas_validas"] += 1
        if len(self.buffers[key]) >= self.chunk_rows:
            self._flush(key)

    def _reject(self, src: Path, n: int, line: str, reason: str):
        self.stats["lineas_invalidas"] += 1
        self.quarantine.append({"source_file": src.name, "line_no": n, "reason": reason,
                                "line": line.rstrip("\r\n")[:65536]})

    def run(self) -> dict:
        done: list[Path] = []
        try:
            for f in raw_files(self.root):
                if self.now - f.stat().st_mtime < self.min_age:
                    self.stats["archivos_recientes_omitidos"] += 1
                    continue
                with _open_text(f) as fh:
                    for n, line in enumerate(fh, 1):
                        self._process_line(f, n, line)
                self.stats["archivos_leidos"] += 1
                done.append(f)
            for key in list(self.buffers):
                self._flush(key)
        except BaseException:
            self._rollback()
            raise
        self._commit()
        self.stats["archivo_cuarentena"] = str(self._write_quarantine() or "-")
        # El RAW solo se borra/mueve cuando todo quedó escrito
        if self.keep_processed and done:
            pdir = self.root / "processed"
            pdir.mkdir(parents=True, exist_ok=True)
            for f in done:
                shutil.move(str(f), str(pdir / f.name))
        else:
            for f in done:
                f.unlink()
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
                   help=f"máximo de filas por archivo part-*.parquet (por defecto {DEFAULT_CHUNK})")
    p.add_argument("--keep-processed", action="store_true",
                   help="mover el RAW procesado a <root>/processed/ en lugar de borrarlo")
    p.add_argument("--min-age-seconds", type=int, default=120,
                   help="no procesar archivos modificados hace menos de N segundos "
                        "(se siguen escribiendo); por defecto 120")
    p.add_argument("--policy", default=str(L.DEFAULT_POLICY),
                   help="ruta de la política de redacción (por defecto redaction_policy.json)")
    return p


def main(argv=None) -> int:
    L.utf8_console()
    args = build_parser().parse_args(argv)
    if not (Path(args.root) / "raw").is_dir():
        print(f"No existe {Path(args.root) / 'raw'}: nada que recolectar.")
        return 0
    stats = Collector(args.root, args.chunk_rows, args.keep_processed, args.min_age_seconds,
                      L.Policy.load(args.policy)).run()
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
        ("archivo_cuarentena", "Archivo de cuarentena"),
    ]
    for k, label in labels:
        print(f"  {label:<48} {stats[k]}")
    destino = "movido a processed/" if args.keep_processed else "eliminado"
    print(f"  RAW procesado: {destino}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
