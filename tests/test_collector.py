import gzip
import json
import os
import time

import pyarrow.parquet as pq

import collector
import lakelib as L
from conftest import OLD, dlk, write_raw


def lake_rows(root):
    files = sorted((root / "lake").rglob("*.parquet"))
    return [r for f in files for r in pq.read_table(f).to_pylist()]


def quarantine_entries(root):
    out = []
    for f in (root / "quarantine").glob("*.jsonl"):
        out += [json.loads(l) for l in f.read_text(encoding="utf-8").splitlines()]
    return out


def test_invalid_lines_go_to_quarantine_with_reason(tmp_path):
    bad_status = dlk(status="200")
    no_trace = dlk()
    del no_trace["trace_id"]
    write_raw(tmp_path, "gateway-gw1-20261116-13.jsonl", [
        "DLK " + json.dumps(dlk()),
        'DLK {"ts":"2026-11-16T13:00:00.000Z","service":"gat',  # cortada
        json.dumps(bad_status),
        "DLK " + json.dumps(no_trace),
        json.dumps(dlk(ts="16/11/2026 13:00")),
        json.dumps(dlk(request_body="texto libre")),
        json.dumps(dlk(service="../../etc")),
    ])
    stats = collector.Collector(tmp_path).run()
    assert stats["lineas_validas"] == 1
    assert stats["lineas_invalidas"] == 6
    reasons = [q["reason"] for q in quarantine_entries(tmp_path)]
    assert any("JSON inválido" in r for r in reasons)
    assert any("status" in r for r in reasons)
    assert any("trace_id" in r for r in reasons)
    assert any("ts" in r for r in reasons)
    assert any("request_body" in r for r in reasons)
    assert any("service" in r for r in reasons)
    assert all(q["source_file"] == "gateway-gw1-20261116-13.jsonl" and q["line_no"] > 1
               for q in quarantine_entries(tmp_path))
    # Nada inválido llega al lago ni crea particiones raras
    assert len(lake_rows(tmp_path)) == 1
    assert not (tmp_path / "etc").exists()


def test_quarantine_stores_the_scrubbed_line(tmp_path):
    """Como scrub_line del starter: contraseñas, tokens, correos y JWT redactados, <= 2000 caracteres."""
    jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiI0MiJ9.c2lnbmF0dXJh"
    cortada = ('DLK {"ts":"2026-11-16T13:00:00.000Z","service":"auth","request_body":{"usuario":"ana",'
               '"password":"Secreta123","correo":"ana.gomez@uptc.edu.co","authorization":"Bearer ' + jwt + '"')
    sin_trace = dlk(request_body={"clave": "x1", "email": "luis@gmail.com", "token": jwt})
    del sin_trace["trace_id"]
    larga = 'DLK {"ts":"2026-11-16T13:00:00.000Z","basura":"' + "x" * 5000
    write_raw(tmp_path, "auth-a1-20261116-13.jsonl", [cortada, json.dumps(sin_trace), larga])
    stats = collector.Collector(tmp_path).run()
    assert stats["lineas_invalidas"] == 3
    entries = quarantine_entries(tmp_path)
    texto = json.dumps(entries, ensure_ascii=False)
    for secreto in ("Secreta123", "ana.gomez@uptc.edu.co", "luis@gmail.com", jwt, "x1", "eyJ"):
        assert secreto not in texto
    assert "<redactado>" in texto
    assert all(len(q["line"]) <= 2000 for q in entries)
    assert any(len(q["line"]) == 2000 for q in entries)        # la línea larga se recorta


def test_noise_options_and_prefix_handling(tmp_path):
    write_raw(tmp_path, "auth-a1-20261116-13.jsonl", [
        "POST /api/auth/login 200 54.321 ms - 210",
        "2026-11-16 13:00:01  INFO [main] o.s.b.StartupInfoLogger - Started",
        json.dumps({"evento": "ReservaIncierta", "trace_id": "x"}),   # JSON de otro logger
        "",
        "DLK " + json.dumps(dlk(service="auth", method="POST", path="/api/auth/login",
                                request_body="<omitido>")),
        json.dumps(dlk(service="auth", method="OPTIONS", path="/api/auth/login")),
        json.dumps(dlk(service="auth", trace_id="t2")),
    ])
    stats = collector.Collector(tmp_path).run()
    assert stats["lineas_validas"] == 2
    assert stats["options_descartadas"] == 1
    assert stats["lineas_ruido"] == 4
    assert stats["lineas_invalidas"] == 0
    rows = lake_rows(tmp_path)
    assert {r["method"] for r in rows} == {"POST", "GET"}
    assert {r["body_kind"] for r in rows} == {"omitido", "vacio"}


def test_output_schema_partitions_and_no_user_id(tmp_path):
    write_raw(tmp_path, "inscripciones-i1-20261116-23.jsonl", [
        dlk(service="inscripciones", method="POST", path="/api/inscripciones/65a1b2c3d4e5f60718293a4b/notas",
            request_body={"tipo": "parcial1", "valor": 4.5, "nombre": "Ana"}, user_id="42"),
        dlk(service="inscripciones", ts="2026-11-17T00:00:00.001Z", trace_id="t2"),
    ])
    collector.Collector(tmp_path).run()
    parts = sorted(p.relative_to(tmp_path / "lake").as_posix()
                   for p in (tmp_path / "lake").rglob("*.parquet"))
    assert parts[0].startswith("year=2026/month=11/day=16/service=inscripciones/part-")
    assert parts[1].startswith("year=2026/month=11/day=17/service=inscripciones/part-")
    f = next((tmp_path / "lake").rglob("*.parquet"))
    schema = pq.read_schema(f)
    assert schema.equals(L.SCHEMA, check_metadata=False)
    assert "user_id" not in schema.names
    assert str(schema.field("ts").type) == "timestamp[ms, tz=UTC]"
    row = [r for r in lake_rows(tmp_path) if r["method"] == "POST"][0]
    assert row["route"] == "/api/inscripciones/:id/notas"
    assert json.loads(row["request_body"]) == {"tipo": "parcial1", "valor": 4.5}
    assert row["user_hash"] == L.user_hash("42", "sal-de-pruebas")
    assert "42" not in json.dumps([str(v) for v in row.values()])


def test_chunk_rows_and_gz_and_keep_processed(tmp_path):
    lines = [dlk(trace_id=f"t{i}") for i in range(25)]
    write_raw(tmp_path, "gateway-gw1-20261116-13.jsonl", lines[:10])
    gz = tmp_path / "raw" / "gateway-gw2-20261116-13.jsonl.gz"
    with gzip.open(gz, "wt", encoding="utf-8") as fh:
        fh.write("\n".join("DLK " + json.dumps(l) for l in lines[10:]) + "\n")
    os.utime(gz, (OLD, OLD))
    stats = collector.Collector(tmp_path, chunk_rows=10, keep_processed=True).run()
    assert stats["archivos_leidos"] == 2 and stats["lineas_validas"] == 25
    assert stats["archivos_escritos"] == 3     # 10 + 10 + 5
    assert sorted(p.name for p in (tmp_path / "processed").iterdir()) == [
        "gateway-gw1-20261116-13.jsonl", "gateway-gw2-20261116-13.jsonl.gz"]
    assert not list((tmp_path / "raw").iterdir())


def test_recent_files_are_skipped_and_raw_deleted_by_default(tmp_path):
    write_raw(tmp_path, "gateway-gw1-20261116-13.jsonl", [dlk()])
    write_raw(tmp_path, "gateway-gw1-20261127-20.jsonl", [dlk(trace_id="x")], mtime=time.time())
    stats = collector.Collector(tmp_path, min_age_seconds=120).run()
    assert stats["archivos_leidos"] == 1 and stats["archivos_recientes_omitidos"] == 1
    assert [p.name for p in (tmp_path / "raw").iterdir()] == ["gateway-gw1-20261127-20.jsonl"]
    assert not (tmp_path / "processed").exists()


def test_interruption_between_write_and_delete_does_not_duplicate(tmp_path, monkeypatch):
    """Se cae justo después de escribir los Parquet y antes de borrar el RAW:
    al reanudar, los mismos part-<hash>-<n> se sobrescriben y no hay duplicados."""
    write_raw(tmp_path, "gateway-gw1-20261116-13.jsonl", [dlk(trace_id=f"a{i}") for i in range(7)]
              + ["DLK {roto"])
    write_raw(tmp_path, "materias-m1-20261116-13.jsonl", [dlk(service="materias", trace_id=f"b{i}")
                                                           for i in range(5)])

    def crash(self, f):
        raise KeyboardInterrupt("apagón")
    monkeypatch.setattr(collector.Collector, "_dispose", crash)
    try:
        collector.Collector(tmp_path, chunk_rows=3).run()
    except KeyboardInterrupt:
        pass
    assert len(lake_rows(tmp_path)) == 7          # el primer RAW quedó escrito...
    assert len(list((tmp_path / "raw").iterdir())) == 2   # ...pero ningún RAW se borró
    monkeypatch.undo()

    names_before = {p.name for p in (tmp_path / "lake").rglob("*.parquet")}
    stats = collector.Collector(tmp_path, chunk_rows=3).run()
    rows = lake_rows(tmp_path)
    assert len(rows) == 12 == stats["lineas_validas"]
    assert len({(r["trace_id"], r["ts"]) for r in rows}) == 12     # sin duplicados
    assert names_before <= {p.name for p in (tmp_path / "lake").rglob("*.parquet")}
    assert not list((tmp_path / "raw").iterdir())
    assert len(quarantine_entries(tmp_path)) == 1                  # la cuarentena tampoco se duplica
    assert not list((tmp_path / "lake").rglob(".tmp-*"))


def test_part_names_derive_from_raw_and_block(tmp_path):
    raw = write_raw(tmp_path, "gateway-gw1-20261116-13.jsonl", [dlk(trace_id=f"t{i}") for i in range(5)])
    rid = collector.raw_id(raw)
    collector.Collector(tmp_path, chunk_rows=2).run()
    names = sorted(p.name for p in (tmp_path / "lake").rglob("*.parquet"))
    assert names == [f"part-{rid}-0000.parquet", f"part-{rid}-0001.parquet", f"part-{rid}-0002.parquet"]


def test_purge_quarantine_older_than_n_days(tmp_path):
    qdir = tmp_path / "quarantine"
    qdir.mkdir()
    now = time.time()
    old, recent = qdir / "viejo.jsonl", qdir / "reciente.jsonl"
    for f, age_days in ((old, 8), (recent, 2)):
        f.write_text("{}\n")
        os.utime(f, (now - age_days * 86400, now - age_days * 86400))
    stats = collector.Collector(tmp_path, now=now, purge_quarantine_days=7).run()
    assert stats["cuarentena_purgada"] == 1
    assert not old.exists() and recent.exists()
    assert collector.Collector(tmp_path, now=now, purge_quarantine_days=0).run()["cuarentena_purgada"] == 0
    assert recent.exists()
    assert collector.main(["--root", str(tmp_path), "--purge-quarantine-days", "1"]) == 0
    assert not recent.exists()
