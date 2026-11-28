import json
import os
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import collector  # noqa: E402
import generate_requests  # noqa: E402

OLD = 1_700_000_000  # mtime "viejo" para que el colector no salte los archivos


@pytest.fixture(autouse=True)
def _salt(monkeypatch):
    monkeypatch.setenv("DLK_HASH_SALT", "sal-de-pruebas")


def dlk(**over):
    """Línea DLK válida (dict) con valores por defecto."""
    rec = {
        "ts": "2026-11-16T13:00:04.527Z", "service": "gateway", "instance": "gw1",
        "trace_id": "abc123", "method": "GET", "path": "/api/materias", "query": None,
        "status": 200, "latency_ms": 12, "user_id": "42", "role": "ADMIN",
        "idempotency_key": None, "error_type": None, "request_body": None,
    }
    rec.update(over)
    return rec


def write_raw(root: Path, name: str, lines, mtime=OLD) -> Path:
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    path = raw / name
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for line in lines:
            fh.write((line if isinstance(line, str) else json.dumps(line)) + "\n")
    os.utime(path, (mtime, mtime))
    return path


@pytest.fixture(scope="session")
def generated_lake(tmp_path_factory):
    """Lago construido con el generador + colector (una vez por sesión)."""
    os.environ["DLK_HASH_SALT"] = "sal-de-pruebas"
    root = tmp_path_factory.mktemp("lake")
    generate_requests.generate(root, date(2026, 11, 16), days=2, seed=11, users=80)
    stats = collector.Collector(root, chunk_rows=200).run()
    return root, stats
