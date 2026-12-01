#!/usr/bin/env python3
"""Sube SOLO <root>/lake/ al almacenamiento en la nube (hoy: AWS S3).

raw/, quarantine/ y processed/ nunca se suben: el plan se arma recorriendo
únicamente <root>/lake/**/*.parquet.
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

import lakelib as L

ENV_VARS = {
    "AWS_ACCESS_KEY_ID": "obligatoria",
    "AWS_SECRET_ACCESS_KEY": "obligatoria",
    "AWS_SESSION_TOKEN": "opcional (credenciales temporales, p. ej. AWS Academy)",
    "AWS_REGION": "obligatoria (p. ej. us-east-1)",
}
REQUIRED_ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION")
NOT_IMPLEMENTED = ("azure", "gcp", "ibm")


def _join(prefix: str, rel: str) -> str:
    prefix = (prefix or "").strip("/")
    return f"{prefix}/{rel}" if prefix else rel


def plan(root, prefix: str = "") -> tuple[list[tuple[Path, str]], list[str]]:
    """(archivos locales -> clave S3, prefijos de las particiones locales).
    Solo mira <root>/lake; ignora temporales (.tmp-*) y enlaces que salgan del lago."""
    lake = L.lake_dir(root).resolve()
    files, partitions = [], []
    for part, _day, _svc in L.iter_partitions(root):
        rel_part = part.resolve().relative_to(lake).as_posix()
        partitions.append(_join(prefix, rel_part) + "/")
        for f in L.parquet_files(part):
            if f.name.startswith("."):
                continue
            real = f.resolve()
            if lake not in real.parents:
                continue
            files.append((f, _join(prefix, real.relative_to(lake).as_posix())))
    return files, partitions


def s3_client_from_env():
    missing = [k for k in REQUIRED_ENV if not os.environ.get(k)]
    if missing:
        raise SystemExit("Faltan variables de entorno: " + ", ".join(missing)
                         + " (ver python upload.py --help)")
    import boto3  # import tardío: --help y --dry-run no lo necesitan

    session = boto3.session.Session(
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN") or None,
        region_name=os.environ["AWS_REGION"],
    )
    return session.client("s3")


def list_remote(client, bucket: str, prefix: str) -> dict[str, int]:
    out = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            out[obj["Key"]] = obj["Size"]
    return out


class LocalBucket:
    """--cloud local (como en el starter): una carpeta hace de bucket, para practicar sin nube.
    Imita los tres métodos del cliente S3 que usa run()."""

    def get_paginator(self, _name):
        class _Pages:
            def paginate(self, Bucket, Prefix):
                base = Path(Bucket)
                contents = []
                if base.is_dir():
                    for f in sorted(base.rglob("*")):
                        key = f.relative_to(base).as_posix()
                        if f.is_file() and key.startswith(Prefix):
                            contents.append({"Key": key, "Size": f.stat().st_size})
                yield {"Contents": contents}
        return _Pages()

    def upload_file(self, path, bucket, key):
        dest = Path(bucket) / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, dest)

    def delete_objects(self, Bucket, Delete):
        for obj in Delete["Objects"]:
            (Path(Bucket) / obj["Key"]).unlink(missing_ok=True)


def run(root, bucket, prefix="", prune=False, dry_run=False, client=None, out=sys.stdout,
        scheme="s3://") -> dict:
    files, partitions = plan(root, prefix)
    stats = {"subidos": 0, "sin_cambios": 0, "borrados": 0}
    have_creds = all(os.environ.get(k) for k in REQUIRED_ENV)
    if client is None and (not dry_run or have_creds):
        client = s3_client_from_env()

    remote: dict[str, int] = {}
    if client is not None:
        for pref in partitions:
            remote.update(list_remote(client, bucket, pref))
    elif dry_run:
        print("  (dry-run sin credenciales: no se consulta el bucket; se listan todas las subidas"
              + ("; --prune necesita credenciales para saber qué borrar" if prune else "") + ")",
              file=out)

    local_keys = set()
    tag = "[dry-run] " if dry_run else ""
    for path, key in files:
        local_keys.add(key)
        size = path.stat().st_size
        if remote.get(key) == size:
            stats["sin_cambios"] += 1
            continue
        print(f"  {tag}SUBIR  {path.as_posix()} -> {scheme}{bucket}/{key}", file=out)
        if not dry_run:
            client.upload_file(str(path), bucket, key)
        stats["subidos"] += 1

    if prune and client is not None:
        stale = sorted(k for k in remote if k not in local_keys)
        for k in stale:
            print(f"  {tag}BORRAR {scheme}{bucket}/{k}", file=out)
        if stale and not dry_run:
            for i in range(0, len(stale), 1000):
                client.delete_objects(Bucket=bucket, Delete={
                    "Objects": [{"Key": k} for k in stale[i:i + 1000]], "Quiet": True})
        stats["borrados"] = len(stale)
    return stats


def build_parser() -> argparse.ArgumentParser:
    env_help = "\n".join(f"  {k:<22} {v}" for k, v in ENV_VARS.items())
    p = argparse.ArgumentParser(
        description="Sube SOLO <root>/lake/ (nunca raw/, quarantine/ ni processed/) a "
                    "s3://BUCKET/[PREFIX/]year=.../month=.../day=.../service=.../part-*.parquet.",
        epilog="Credenciales SOLO por variables de entorno (nunca por argumentos ni archivos):\n"
               + env_help
               + "\n\nEjemplos:\n"
                 "  python upload.py --root datalake --cloud aws --bucket logs-datalake --dry-run\n"
                 "  python upload.py --root datalake --cloud aws --bucket logs-datalake --prefix simulado --prune\n"
                 "  python upload.py --root datalake --cloud local --bucket ./bucket_simulado",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (contiene lake/)")
    p.add_argument("--cloud", required=True, choices=["aws", "local", *NOT_IMPLEMENTED],
                   help="proveedor: 'aws' (S3) o 'local' (una carpeta hace de bucket, para practicar); "
                        "azure/gcp/ibm aún no están implementados")
    p.add_argument("--bucket", required=True, help="nombre del bucket (con --cloud local, la carpeta destino)")
    p.add_argument("--prefix", default="", help="prefijo opcional dentro del bucket")
    p.add_argument("--prune", action="store_true",
                   help="borrar en el bucket los objetos de las particiones subidas que ya no "
                        "existen localmente (p. ej. los pequeños reemplazados por compact.py)")
    p.add_argument("--dry-run", action="store_true", help="mostrar qué se subiría/borraría sin hacerlo")
    return p


def main(argv=None) -> int:
    L.utf8_console()
    args = build_parser().parse_args(argv)
    if args.cloud in NOT_IMPLEMENTED:
        print(f"--cloud {args.cloud}: no implementado (por ahora solo aws).")
        return 2
    if not L.lake_dir(args.root).is_dir():
        print(f"No existe {L.lake_dir(args.root)}: nada que subir.")
        return 0
    local = args.cloud == "local"
    scheme = "local:" if local else "s3://"
    print(f"Subida de {L.lake_dir(args.root)} a {scheme}{args.bucket}/{args.prefix.strip('/')}"
          + (" (dry-run)" if args.dry_run else ""))
    stats = run(args.root, args.bucket, args.prefix, args.prune, args.dry_run,
                client=LocalBucket() if local else None, scheme=scheme)
    verbo = ("por subir", "por borrar") if args.dry_run else ("subidos", "borrados")
    print(f"  {verbo[0]}: {stats['subidos']}  sin cambios: {stats['sin_cambios']}  "
          f"{verbo[1]}: {stats['borrados']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
