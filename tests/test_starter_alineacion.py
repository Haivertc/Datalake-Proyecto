"""Lo que se alineó con el starter del profesor: LOG_SALT, ids de negocio, retention.py,
upload --cloud local, q8 de idempotencia y fetch_cloudwatch.py."""
import io
import json
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

import collector
import compact
import fetch_cloudwatch
import lakelib as L
import queries
import retention
import upload
from conftest import dlk, write_raw

EST = "65a1b2c3d4e5f60718293a4b"


# --- 3. LOG_SALT -------------------------------------------------------------
def test_log_salt_is_an_alias_and_dlk_hash_salt_wins(monkeypatch):
    monkeypatch.delenv("DLK_HASH_SALT")
    monkeypatch.setenv("LOG_SALT", "sal-del-starter")
    assert L.get_salt() == "sal-del-starter"
    monkeypatch.setenv("DLK_HASH_SALT", "sal-propia")
    assert L.get_salt() == "sal-propia"


# --- 4. estudiante_id / curso_id --------------------------------------------
def test_ids_come_from_body_path_or_query(tmp_path):
    write_raw(tmp_path, "x-1-20261116-13.jsonl", [
        dlk(trace_id="b", method="POST", path="/api/inscripciones",
            request_body={"estudianteId": EST, "cursoId": 5, "nombre": "Ana"}),
        dlk(trace_id="r1", path=f"/api/estudiantes/{EST}/detalle"),
        dlk(trace_id="r2", path="/api/materias/cursos/12/reservar-cupo", method="POST"),
        dlk(trace_id="r3", path="/api/cursos/3/detalle"),
        dlk(trace_id="q", path="/api/inscripciones", query=f"estudianteId={EST}&cursoId=9"),
        dlk(trace_id="n", path="/api/estudiantes/documentos", request_body=None),
    ])
    collector.Collector(tmp_path).run()
    rows = {r["trace_id"]: r for f in (tmp_path / "lake").rglob("*.parquet") for r in pq.read_table(f).to_pylist()}
    assert (rows["b"]["estudiante_id"], rows["b"]["curso_id"]) == (EST, "5")
    assert (rows["r1"]["estudiante_id"], rows["r1"]["curso_id"]) == (EST, None)
    assert rows["r2"]["curso_id"] == "12" and rows["r3"]["curso_id"] == "3"
    assert (rows["q"]["estudiante_id"], rows["q"]["curso_id"]) == (EST, "9")
    assert (rows["n"]["estudiante_id"], rows["n"]["curso_id"]) == (None, None)
    assert pq.read_schema(next((tmp_path / "lake").rglob("*.parquet"))).field("curso_id").type == pa.string()


def test_compaction_accepts_files_written_before_the_new_columns(tmp_path):
    write_raw(tmp_path, "g-1-20261116-13.jsonl", [dlk(trace_id=f"t{i}") for i in range(3)])
    collector.Collector(tmp_path, chunk_rows=2).run()
    part = next((tmp_path / "lake").rglob("service=gateway"))
    old = next(part.glob("*.parquet"))
    t = pq.read_table(old)
    pq.write_table(t.drop(["estudiante_id", "curso_id"]), old)   # archivo "viejo"
    compact.compact(tmp_path, today=date(2026, 11, 17), out=io.StringIO())
    files = list(part.glob("*.parquet"))
    assert len(files) == 1 and pq.read_table(files[0]).num_rows == 3
    assert pq.read_schema(files[0]).equals(L.SCHEMA, check_metadata=False)


# --- 1. retention.py y upload --cloud local ---------------------------------
def _lake_with_days(tmp_path, days):
    write_raw(tmp_path, "g-1.jsonl", [dlk(ts=f"2026-11-{d}T10:00:00.000Z", trace_id=f"d{d}") for d in days])
    collector.Collector(tmp_path).run()


def test_retention_simulates_by_default_and_applies_with_flag(tmp_path):
    _lake_with_days(tmp_path, (15, 16, 17, 18))
    out = io.StringIO()
    viejas = retention.retention(tmp_path, days=1, today=date(2026, 11, 18), out=out)
    assert [d.name for d in viejas] == ["day=15", "day=16"]
    assert "borraría" in out.getvalue() and "Simulación" in out.getvalue()
    assert len(retention.day_dirs(tmp_path)) == 4                 # simular no borra
    retention.retention(tmp_path, days=1, today=date(2026, 11, 18), apply=True, out=io.StringIO())
    assert [d.name for _, d in retention.day_dirs(tmp_path)] == ["day=17", "day=18"]
    assert retention.main(["--root", str(tmp_path), "--days", "0", "--today", "2026-11-18"]) == 0


def test_upload_cloud_local_copies_only_lake_and_prunes(tmp_path):
    root, bucket = tmp_path / "dl", tmp_path / "bucket_simulado"
    _lake_with_days(root, (16, 17))
    write_raw(root, "pendiente.jsonl", [dlk()])                   # raw/ nunca se sube
    assert upload.main(["--root", str(root), "--cloud", "local", "--bucket", str(bucket)]) == 0
    subidos = sorted(p.relative_to(bucket).as_posix() for p in bucket.rglob("*") if p.is_file())
    assert subidos and all(k.startswith("year=2026/month=11/day=") for k in subidos)
    # Tras compactar, --prune borra en el "bucket" los archivos pequeños reemplazados
    viejo = bucket / subidos[0]
    nuevo_sobrante = viejo.with_name("part-viejo.parquet")
    nuevo_sobrante.write_bytes(b"x")
    assert upload.main(["--root", str(root), "--cloud", "local", "--bucket", str(bucket), "--prune"]) == 0
    assert not nuevo_sobrante.exists() and viejo.exists()


# --- 5. q8: más de una inscripción creada por clave -------------------------
def _insc(trace, key, reserva=True, status=201, error=None):
    lines = [dlk(service="inscripciones", trace_id=trace, method="POST", path="/api/inscripciones",
                 status=status, idempotency_key=key, error_type=error,
                 request_body={"estudianteId": EST, "cursoId": "5"})]
    if reserva:
        lines.append(dlk(service="materias", trace_id=trace, method="POST",
                         path="/api/materias/cursos/5/reservar-cupo", status=200))
    return lines


def _q8(tmp_path, lines):
    write_raw(tmp_path, "i-1.jsonl", lines)
    collector.Collector(tmp_path).run()
    _h, rows = queries.run_query(queries.connect(tmp_path), "q8")
    return {r[0]: r[1] for r in rows}


def test_q8_ignores_idempotent_replays(tmp_path):
    # creación + réplica (sin reservar cupo) + réplica marcada por el middleware
    res = _q8(tmp_path, _insc("t1", "k1") + _insc("t2", "k1", reserva=False)
              + _insc("t3", "k1", reserva=False, error="IdempotentReplay") + _insc("t4", "k2"))
    assert res["claves con más de una inscripción creada"] == 0
    assert res["claves con 201 repetido solo por réplicas idempotentes (informativo)"] == 1
    assert res["respuestas 201 que son réplicas (sin reservar cupo; informativo)"] == 2


def test_q8_detects_a_key_that_created_twice(tmp_path):
    res = _q8(tmp_path, _insc("t1", "k1") + _insc("t2", "k1"))     # las dos reservaron cupo
    assert res["claves con más de una inscripción creada"] == 1


def test_q8_is_zero_on_generated_data(generated_lake):
    root, _ = generated_lake
    _h, rows = queries.run_query(queries.connect(root), "q8")
    assert rows[0][1] == 0


# --- 8. fetch_cloudwatch.py -------------------------------------------------
class FakeLogs:
    def __init__(self, events):
        self.events = events          # grupo -> [(timestamp_ms, mensaje)]
        self.calls = []

    def get_paginator(self, name):
        fake = self

        class P:
            def paginate(self, **kw):
                fake.calls.append((name, kw))
                if name == "describe_log_groups":
                    yield {"logGroups": [{"logGroupName": g} for g in fake.events if g.startswith(kw["logGroupNamePrefix"])]}
                    return
                evs = [{"timestamp": t, "message": m} for t, m in fake.events[kw["logGroupName"]]
                       if t >= kw.get("startTime", 0) and ("filterPattern" not in kw or "DLK" in m)]
                yield {"events": evs}
        return P()


def test_fetch_cloudwatch_writes_raw_and_only_fetches_new_lines(tmp_path):
    t0 = 1_763_301_600_000   # 2025-11-16 14:00 UTC
    linea = "DLK " + json.dumps(dlk(ts="2026-11-16T13:00:00.000Z"))
    fake = FakeLogs({"/ecs/gateway": [(t0, linea), (t0 + 1000, "GET /x 200 1 ms"), (t0 + 2000, linea)],
                     "/ecs/auth": [(t0, linea)], "/otro/grupo": [(t0, linea)]})
    groups = fetch_cloudwatch.discover_groups(fake, "/ecs/")
    assert groups == ["/ecs/auth", "/ecs/gateway"]
    res = fetch_cloudwatch.fetch(tmp_path, fake, groups, out=io.StringIO())
    assert res == {"/ecs/auth": 1, "/ecs/gateway": 2}           # el ruido sin DLK no se baja
    files = sorted((tmp_path / "raw").glob("cw-*.jsonl"))
    assert [f.name.rsplit("-", 1)[0] for f in files] == ["cw-ecs-auth-20251116-14", "cw-ecs-gateway-20251116-14"]
    state = json.loads((tmp_path / "cloudwatch_state.json").read_text())
    assert state["/ecs/gateway"]["siguiente_ms"] == t0 + 2001
    # Segunda corrida: nada nuevo; luego llega una línea más y solo se baja esa
    assert fetch_cloudwatch.fetch(tmp_path, fake, groups, out=io.StringIO()) == {"/ecs/auth": 0, "/ecs/gateway": 0}
    fake.events["/ecs/gateway"].append((t0 + 5000, linea))
    assert fetch_cloudwatch.fetch(tmp_path, fake, groups, out=io.StringIO())["/ecs/gateway"] == 1
    # Lo bajado entra al lago por el colector de siempre
    stats = collector.Collector(tmp_path).run()
    assert stats["lineas_validas"] == 4 and stats["archivos_recientes_omitidos"] == 0


def test_fetch_cloudwatch_dry_run_does_not_write(tmp_path):
    fake = FakeLogs({"/ecs/gateway": [(1_763_301_600_000, "DLK {}")]})
    assert fetch_cloudwatch.fetch(tmp_path, fake, ["/ecs/gateway"], dry_run=True, out=io.StringIO()) == {"/ecs/gateway": 1}
    assert not (tmp_path / "raw").exists() and not (tmp_path / "cloudwatch_state.json").exists()
