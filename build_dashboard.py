#!/usr/bin/env python3
"""Construye dashboard/index.html: UN archivo autocontenido (sin internet ni CDN)
con los agregados de agregados/ incrustados como JSON (paso 8 de la guía).

Toma la plantilla dashboard/plantilla.html (CSS y gráficos SVG propios en
JavaScript), lee todos los CSV y metadata.json de --agregados, los convierte a
tablas columnares (con diccionario para los textos repetidos) y los inserta en
la plantilla. Si existe dashboard/vendor/*.js, se incrusta también (hoy no hace
falta: los gráficos son SVG propios).

  python build_dashboard.py [--agregados agregados] [--out dashboard/index.html]
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLANTILLA = HERE / "dashboard" / "plantilla.html"
MARCA = "__DATOS__"


def parse(value: str):
    if value == "":
        return None
    if value in ("True", "False"):
        return value == "True"
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        return value


def columnar(path: Path) -> dict:
    """CSV -> {"cols", "n", "data": {col: [...]}, "dict": {col: [únicos]}}."""
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        cols = next(reader)
        rows = [[parse(v) for v in r] for r in reader]
    data, dicts = {}, {}
    for j, c in enumerate(cols):
        vals = [r[j] for r in rows]
        texts = [v for v in vals if isinstance(v, str)]
        uniques = list(dict.fromkeys(vals))
        if texts and len(uniques) <= max(8, len(vals) // 4):
            idx = {u: i for i, u in enumerate(uniques)}
            dicts[c] = uniques
            data[c] = [idx[v] for v in vals]
        else:
            data[c] = vals
    return {"cols": cols, "n": len(rows), "data": data, "dict": dicts}


def build(agregados: Path, out: Path) -> dict:
    meta_path = agregados / "metadata.json"
    if not meta_path.exists():
        raise SystemExit(f"Falta {meta_path}: corra antes export_agregados.py")
    metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    tablas = {p.stem: columnar(p) for p in sorted(agregados.glob("*.csv"))}
    faltan = [n for n in metadata["archivos"] if Path(n).stem not in tablas]
    if faltan:
        raise SystemExit(f"Faltan CSV declarados en metadata.json: {faltan}")
    payload = json.dumps({"metadata": metadata, "tablas": tablas}, ensure_ascii=False, separators=(",", ":"))
    payload = payload.replace("</", "<\\/")  # que ningún texto cierre el <script>
    html = PLANTILLA.read_text(encoding="utf-8")
    if html.count(MARCA) != 1:
        raise SystemExit(f"La plantilla debe tener exactamente una marca {MARCA}")
    vendor = sorted((HERE / "dashboard" / "vendor").glob("*.js")) if (HERE / "dashboard" / "vendor").is_dir() else []
    if vendor:
        libs = "\n".join(f"<script>/* {p.name} */\n{p.read_text(encoding='utf-8')}\n</script>" for p in vendor)
        html = html.replace('<script type="application/json"', libs + '\n<script type="application/json"', 1)
    html = html.replace(MARCA, payload)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html, encoding="utf-8", newline="\n")
    return {"bytes": out.stat().st_size, "tablas": {k: v["n"] for k, v in tablas.items()}, "vendor": [p.name for p in vendor]}


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    p = argparse.ArgumentParser(description="Construye dashboard/index.html autocontenido con los agregados incrustados.",
                                epilog="Ejemplo: python build_dashboard.py")
    p.add_argument("--agregados", default=str(HERE / "agregados"), help="carpeta con los CSV y metadata.json")
    p.add_argument("--out", default=str(HERE / "dashboard" / "index.html"), help="HTML de salida")
    args = p.parse_args(argv)
    info = build(Path(args.agregados), Path(args.out))
    print(f"{args.out}: {info['bytes'] / 1024:.0f} KB, {len(info['tablas'])} tablas incrustadas"
          + (f", librerías: {', '.join(info['vendor'])}" if info["vendor"] else ", sin librerías externas"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
