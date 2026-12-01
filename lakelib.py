"""Piezas compartidas del datalake: contrato de entrada, esquema Parquet,
normalización de rutas, política de redacción, hash de usuario y rutas del lago.

Lo usan collector.py, compact.py, report.py, upload.py, queries.py y los tests.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode

import pyarrow as pa

HERE = Path(__file__).resolve().parent
DEFAULT_POLICY = HERE / "redaction_policy.json"

PREFIX = "DLK "

# ---------------------------------------------------------------------------
# Esquema Parquet (fijo, tipos explícitos)
# ---------------------------------------------------------------------------
# year/month/day/service NO van dentro del archivo: salen de la ruta de la
# partición (hive). Así DuckDB/Athena no ven la columna dos veces.
SCHEMA = pa.schema(
    [
        pa.field("ts", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("instance", pa.string(), nullable=False),
        pa.field("trace_id", pa.string(), nullable=False),
        pa.field("method", pa.string(), nullable=False),
        pa.field("path", pa.string(), nullable=False),
        pa.field("route", pa.string(), nullable=False),
        pa.field("query", pa.string()),
        pa.field("status", pa.int16(), nullable=False),
        pa.field("latency_ms", pa.int64(), nullable=False),
        pa.field("user_hash", pa.string()),
        pa.field("role", pa.string()),
        pa.field("idempotency_key", pa.string()),
        pa.field("error_type", pa.string()),
        pa.field("body_kind", pa.string(), nullable=False),
        pa.field("request_body", pa.string()),
        # Ids de negocio para consultar sin parsear JSON (como el starter): del cuerpo, la ruta o la query
        pa.field("estudiante_id", pa.string()),
        pa.field("curso_id", pa.string()),
    ]
)
COLUMNS = SCHEMA.names

# ---------------------------------------------------------------------------
# Contrato de entrada (línea DLK)
# ---------------------------------------------------------------------------
FIELDS = [
    "ts", "service", "instance", "trace_id", "method", "path", "query", "status",
    "latency_ms", "user_id", "role", "idempotency_key", "error_type", "request_body",
]
REQUIRED = ["ts", "service", "instance", "trace_id", "method", "path", "status", "latency_ms"]
NULLABLE_TEXT = ["query", "user_id", "role", "idempotency_key", "error_type"]

BODY_MARKERS = {
    "<no-json>": "binario",
    "<omitido>": "omitido",
    "<demasiado-grande>": "demasiado_grande",
}
BODY_KINDS = ("json", "binario", "omitido", "demasiado_grande", "vacio")

METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
SERVICE_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")  # se usa como nombre de carpeta
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$")


class InvalidLine(ValueError):
    """Línea DLK que no cumple el contrato; el mensaje es el motivo de cuarentena."""


def parse_ts(value: str) -> datetime:
    if not isinstance(value, str) or not TS_RE.match(value):
        raise InvalidLine("ts no es ISO-8601 con zona (p. ej. 2026-11-16T13:00:00.123Z)")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise InvalidLine(f"ts inválido: {exc}") from None
    return dt.astimezone(timezone.utc)


def split_line(line: str) -> tuple[str | None, bool]:
    """(JSON de la línea, tenía prefijo "DLK "). JSON None = ruido (morgan,
    Spring, líneas vacías...). Sin prefijo, solo se considera si empieza por '{'."""
    s = line.strip().lstrip("﻿")
    if s.startswith(PREFIX):
        return s[len(PREFIX):].strip(), True
    if s.startswith("{"):
        return s, False
    return None, False


DLK_HINT_KEYS = ("service", "method", "path", "status")


def looks_like_dlk(obj) -> bool:
    """Una línea JSON SIN prefijo puede ser de otro logger (p. ej. los eventos
    {"evento": ...} de Inscripciones): solo es DLK si trae campos del contrato."""
    return isinstance(obj, dict) and any(k in obj for k in DLK_HINT_KEYS)


def validate(rec: object) -> dict:
    """Valida tipos y obligatorios. Devuelve el registro (con user_id ya en texto)
    o lanza InvalidLine con el motivo."""
    if not isinstance(rec, dict):
        raise InvalidLine("la línea no es un objeto JSON")
    missing = [f for f in REQUIRED if rec.get(f) is None]
    if missing:
        raise InvalidLine("faltan campos obligatorios: " + ", ".join(missing))
    for f in ("service", "instance", "trace_id", "method", "path"):
        if not isinstance(rec[f], str) or not rec[f]:
            raise InvalidLine(f"{f} debe ser texto no vacío")
    if not SERVICE_RE.match(rec["service"]):
        raise InvalidLine("service con caracteres no permitidos")
    if rec["method"] not in METHODS:
        raise InvalidLine(f"method desconocido: {rec['method'][:16]!r}")
    if not rec["path"].startswith("/"):
        raise InvalidLine("path debe empezar por '/'")
    status = rec["status"]
    if isinstance(status, bool) or not isinstance(status, int) or not 100 <= status <= 599:
        raise InvalidLine("status debe ser un entero entre 100 y 599")
    lat = rec["latency_ms"]
    if isinstance(lat, bool) or not isinstance(lat, (int, float)) or lat < 0:
        raise InvalidLine("latency_ms debe ser un número >= 0")
    out = dict(rec)
    out["ts"] = parse_ts(rec["ts"])
    out["latency_ms"] = int(round(lat))
    for f in NULLABLE_TEXT:
        v = rec.get(f)
        if v is None:
            continue
        if f == "user_id" and isinstance(v, int) and not isinstance(v, bool):
            out[f] = str(v)  # tolerancia: algún módulo podría mandarlo numérico
        elif not isinstance(v, str):
            raise InvalidLine(f"{f} debe ser texto o null")
    body = rec.get("request_body")
    if isinstance(body, str) and body not in BODY_MARKERS:
        raise InvalidLine("request_body es texto pero no es un marcador conocido")
    if body is not None and not isinstance(body, (dict, list, str)):
        raise InvalidLine("request_body debe ser objeto JSON, marcador o null")
    return out


# ---------------------------------------------------------------------------
# Rutas
# ---------------------------------------------------------------------------
_ID_RE = re.compile(
    r"^(?:[0-9a-fA-F]{24}"                                   # ObjectId
    r"|\d+"                                                  # numérico
    r"|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$"  # UUID
)


# --- Ids de negocio (estudiante_id, curso_id) ---------------------------------
_EST_PATH = re.compile(r"^/api/estudiantes/([^/?]+)")
_CUR_PATH = re.compile(r"^/api/(?:materias/cursos|cursos)/([^/?]+)")
_NO_ID = {"programas", "documentos"}


def _id_text(v) -> str | None:
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, str)):
        t = str(v).strip()
        return t if t and _ID_RE.match(t) else None
    return None


def extract_ids(path: str, query: str | None, body) -> tuple[str | None, str | None]:
    """(estudiante_id, curso_id) como texto: primero el cuerpo, luego la ruta y por último
    la query. Solo se aceptan valores con forma de id (24 hex, numérico o UUID)."""
    from urllib.parse import parse_qs
    body = body if isinstance(body, dict) else {}
    est, cur = _id_text(body.get("estudianteId")), _id_text(body.get("cursoId"))
    m = _EST_PATH.match(path.split("?", 1)[0])
    if est is None and m and m.group(1).lower() not in _NO_ID:
        est = _id_text(m.group(1))
    m = _CUR_PATH.match(path.split("?", 1)[0])
    if cur is None and m:
        cur = _id_text(m.group(1))
    if query and (est is None or cur is None):
        qs = parse_qs(query)
        est = est or _id_text((qs.get("estudianteId") or [None])[0])
        cur = cur or _id_text((qs.get("cursoId") or [None])[0])
    return est, cur


# --- Cuarentena: la línea se guarda limpia (como scrub_line del starter) --------
SENSITIVE_LINE_RE = re.compile(
    r'("(?:password|contrasena|clave|token|authorization|access_token|refresh_token|accesstoken|refreshtoken'
    r'|documento|cedula|numero|correo|email|telefono)"\s*:\s*)"[^"]*"?', re.I)
JWT_RE = re.compile(r"eyJ[\w-]+\.[\w-]+(\.[\w-]*)?")
QUARANTINE_MAX = 2000


def scrub_line(line: str) -> str:
    """Redacta contraseñas, tokens, correos y JWT de una línea cruda (posiblemente JSON roto)
    antes de guardarla en cuarentena, y la recorta a 2000 caracteres."""
    line = SENSITIVE_LINE_RE.sub(r'\1"<redactado>"', line)
    line = JWT_RE.sub("<token>", line)
    line = EMAIL_RE.sub("<correo>", line)
    return line[:QUARANTINE_MAX]


def normalize_route(path: str) -> str:
    """/api/inscripciones/65a1...f/notas -> /api/inscripciones/:id/notas.
    Además: sin query, sin barras repetidas ni final, en minúsculas."""
    path = path.split("?", 1)[0]
    segs = [s for s in path.split("/") if s]
    out = [":id" if _ID_RE.match(s) else s.lower() for s in segs]
    return "/" + "/".join(out)


# ---------------------------------------------------------------------------
# Política de redacción
# ---------------------------------------------------------------------------
def _norm_key(k: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(k).lower())


EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


class Policy:
    def __init__(self, data: dict):
        self.permitidos: dict[str, list[str]] = {
            k.strip(): list(v) for k, v in data.get("permitidos", {}).items()
        }
        self._prohibidos = {_norm_key(p) for p in data.get("prohibidos", [])}
        self._contiene = [_norm_key(p) for p in data.get("prohibidos_si_contiene", [])]

    @classmethod
    def load(cls, path: str | Path | None = None) -> "Policy":
        with open(path or DEFAULT_POLICY, encoding="utf-8") as fh:
            return cls(json.load(fh))

    def is_forbidden(self, key: str) -> bool:
        n = _norm_key(key)
        return n in self._prohibidos or any(c in n for c in self._contiene)

    def allowed_for(self, method: str, route: str) -> list[str]:
        return self.permitidos.get(f"{method.upper()} {route}", [])

    def scrub(self, value):
        """Quita en cualquier nivel las llaves prohibidas y tapa correos en textos."""
        if isinstance(value, dict):
            return {k: self.scrub(v) for k, v in value.items() if not self.is_forbidden(k)}
        if isinstance(value, list):
            return [self.scrub(v) for v in value]
        if isinstance(value, str) and EMAIL_RE.search(value):
            return "<redactado>"
        return value

    def clean_body(self, method: str, route: str, body) -> tuple[str, str | None]:
        """Devuelve (body_kind, request_body como texto JSON o None)."""
        if body is None:
            return "vacio", None
        if isinstance(body, str):
            return BODY_MARKERS[body], None
        if not isinstance(body, dict):  # arreglo JSON: no hay campos que permitir
            return "json", "{}"
        allowed = set(self.allowed_for(method, route))
        kept = {k: body[k] for k in body if k in allowed and not self.is_forbidden(k)}
        kept = self.scrub(kept)
        return "json", json.dumps(kept, ensure_ascii=False, separators=(",", ":"), sort_keys=True)

    def clean_query(self, query: str | None) -> str | None:
        """Los filtros de búsqueda también pueden traer datos personales
        (?nombre=..., ?correo=...): su valor se reemplaza por <redactado>."""
        if not query:
            return None
        pairs = parse_qsl(query, keep_blank_values=True)
        if not pairs:
            return query if not EMAIL_RE.search(query) else "<redactado>"
        out = []
        for k, v in pairs:
            if self.is_forbidden(k) or EMAIL_RE.search(v):
                v = "<redactado>"
            out.append((k, v))
        return urlencode(out, safe=":,<>")


# ---------------------------------------------------------------------------
# Usuario
# ---------------------------------------------------------------------------
DEV_SALT = "dlk-dev-salt-NO-USAR-EN-PRODUCCION"
_warned = False


def get_salt() -> str:
    global _warned
    # LOG_SALT es el nombre que usa el starter del profesor; si están las dos, manda DLK_HASH_SALT
    salt = os.environ.get("DLK_HASH_SALT") or os.environ.get("LOG_SALT")
    if salt:
        return salt
    if not _warned:
        print("AVISO: DLK_HASH_SALT (o LOG_SALT) no está definida; se usa un valor fijo de desarrollo. "
              "En producción defínela (y no la cambies, o los user_hash dejan de coincidir).",
              file=sys.stderr)
        _warned = True
    return DEV_SALT


def user_hash(user_id: str | None, salt: str) -> str | None:
    if user_id is None or user_id == "":
        return None
    return hashlib.sha256((salt + str(user_id)).encode("utf-8")).hexdigest()[:16]


# ---------------------------------------------------------------------------
# Lago en disco
# ---------------------------------------------------------------------------
def lake_dir(root) -> Path:
    return Path(root) / "lake"


def partition_dir(root, ts: datetime, service: str) -> Path:
    return (lake_dir(root) / f"year={ts.year:04d}" / f"month={ts.month:02d}"
            / f"day={ts.day:02d}" / f"service={service}")


def iter_partitions(root):
    """Particiones (carpetas service=...) en orden, con su fecha y servicio."""
    base = lake_dir(root)
    if not base.is_dir():
        return
    for p in sorted(base.glob("year=*/month=*/day=*/service=*")):
        if not p.is_dir():
            continue
        try:
            y = int(p.parent.parent.parent.name.split("=", 1)[1])
            m = int(p.parent.parent.name.split("=", 1)[1])
            d = int(p.parent.name.split("=", 1)[1])
        except ValueError:
            continue
        yield p, datetime(y, m, d).date(), p.name.split("=", 1)[1]


def conform(table: pa.Table) -> pa.Table:
    """Lleva una tabla al esquema actual: las columnas que falten (archivos escritos antes
    de agregarlas, p. ej. estudiante_id/curso_id) se rellenan con nulos."""
    for f in SCHEMA:
        if f.name not in table.column_names:
            table = table.append_column(f.name, pa.nulls(table.num_rows, f.type))
    return table.select(COLUMNS).cast(SCHEMA)


def parquet_files(partition: Path) -> list[Path]:
    return sorted(f for f in partition.glob("*.parquet") if f.is_file())


def new_part_name() -> str:
    return f"part-{uuid.uuid4().hex}.parquet"


def human_size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


def print_table(headers, rows, out=sys.stdout):
    """Tabla de texto simple (sin dependencias)."""
    rows = [["" if v is None else str(v) for v in r] for r in rows]
    widths = [len(h) for h in headers]
    for r in rows:
        widths = [max(w, len(c)) for w, c in zip(widths, r)]
    line = "  ".join(h.ljust(w) for h, w in zip(headers, widths))
    print(line, file=out)
    print("  ".join("-" * w for w in widths), file=out)
    for r in rows:
        print("  ".join(c.ljust(w) for c, w in zip(r, widths)), file=out)


def utf8_console():
    """En Windows la consola puede ser cp1252: forzar UTF-8 para tildes y ñ."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
