"""Simulador del semestre (generate_semestre.py) a escala pequeña."""
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

import pytest

import collector
import generate_semestre as gs
import lakelib as L
import queries

COT = timezone(timedelta(hours=-5))
SCALE = 0.02        # reproducibilidad y formato (rápido)
SCALE_FORMA = 0.05  # formas del semestre: con menos gente la carga por minuto es muy discreta


def raw_hash(root):
    h = hashlib.sha256()
    for f in sorted((root / "raw").iterdir()):
        h.update(f.name.encode() + f.read_bytes())
    return h.hexdigest()


def run(root, days, seed=42, scale=SCALE, start=date(2026, 2, 1), on_day=None):
    sim = gs.Semester(root, start, days, 3000, seed, scale)
    sim.run(out=None, on_day=on_day)
    return sim


def read_lines(root):
    out = []
    for f in sorted((root / "raw").iterdir()):
        for line in f.read_text(encoding="utf-8").splitlines():
            payload, prefixed = L.split_line(line)
            if payload is None:
                continue
            obj = json.loads(payload)
            if prefixed or L.looks_like_dlk(obj):
                obj["_cot"] = datetime.fromisoformat(obj["ts"].replace("Z", "+00:00")).astimezone(COT)
                out.append(obj)
    return out


def cot(line):
    return line["_cot"]


def is_post_insc(line):
    return line["service"] == "gateway" and line["method"] == "POST" and line["path"] == "/api/inscripciones"


@pytest.fixture(scope="module")
def semestre(tmp_path_factory):
    root = tmp_path_factory.mktemp("sem")
    # Las líneas llegan por on_day (son las mismas que se escriben): releer miles de
    # archivos recién creados es lento en Windows por el antivirus
    lines = []
    sim = run(root, 181, scale=SCALE_FORMA, on_day=lambda d, ls: lines.extend(ls))
    for l in lines:
        l["_cot"] = datetime.fromisoformat(l["ts"].replace("Z", "+00:00")).astimezone(COT)
        l["_md"] = l["_cot"].strftime("%m-%d")
        l["_epoca"] = gs.epoch_of(l["_cot"].date())
    return sim, lines


def test_reproducible_with_same_seed_and_params(tmp_path):
    a, b, c = tmp_path / "a", tmp_path / "b", tmp_path / "c"
    run(a, 12)
    run(b, 12)
    run(c, 12, seed=43)
    assert raw_hash(a) == raw_hash(b)
    assert raw_hash(a) != raw_hash(c)


def test_same_format_and_path_through_collector(tmp_path):
    days = []
    run(tmp_path, 10, on_day=lambda d, ls: days.append(len(ls)))
    assert sum(days) == len(read_lines(tmp_path))              # on_day entrega lo mismo que se escribe
    # Solo RAW .jsonl con nombre <service>-<instance>-AAAAMMDD-HH.jsonl; nada de Parquet
    names = [p.name for p in (tmp_path / "raw").iterdir()]
    assert names and all(re.fullmatch(r"[a-z]+-ip-[\d-]+-\d{8}-\d{2}\.jsonl", n) for n in names)
    assert not list(tmp_path.rglob("*.parquet"))
    for line in read_lines(tmp_path)[:2000]:
        assert [k for k in line if not k.startswith("_")] == L.FIELDS   # los 14 campos, en orden
        L.validate({k: v for k, v in line.items() if not k.startswith("_")})
    stats = collector.Collector(tmp_path, min_age_seconds=0).run()
    assert stats["lineas_invalidas"] == 0 and stats["lineas_validas"] > 0
    con = queries.connect(tmp_path)
    assert all(r[1] == 0 for r in queries.run_query(con, "q9")[1])


def test_population_and_ids(semestre):
    sim, lines = semestre
    roles = {l["role"] for l in lines}
    assert roles <= {"ADMIN", "ESTUDIANTE", None}
    kinds = Counter(sim.st.kind.values())
    assert kinds["ESTUDIANTE"] == round(3000 * SCALE_FORMA) and kinds["DOCENTE"] >= 3 and kinds["ADMIN"] >= 1
    assert all(u.role == "ADMIN" for u in sim.world.users if sim.st.kind[u.user_id] == "DOCENTE")
    for l in lines:
        m = re.match(r"^/api/estudiantes/([^/]+)$", l["path"])
        if m and m.group(1) not in ("programas", "documentos"):
            assert re.fullmatch(r"[0-9a-f]{24}", m.group(1))
        m = re.match(r"^/api/materias/cursos/([^/]+)", l["path"])
        if m:
            assert m.group(1).isdigit()


def test_cupos_come_from_course_state(semestre):
    """El 201 o el 409 salen del estado del cupo: inscribir descuenta, cancelar libera."""
    sim, lines = semestre
    courses = {c.id: c for c in sim.world.courses}
    assert all(0 <= c.inscritos <= c.cupo for c in courses.values())
    net, peak = defaultdict(int), defaultdict(int)
    for l in sorted(lines, key=lambda l: l["ts"]):
        m = re.match(r"^/api/materias/cursos/(\d+)/(reservar|liberar)-cupo$", l["path"])
        if m and l["service"] == "materias" and l["status"] == 200:
            cid = int(m.group(1))
            net[cid] += 1 if m.group(2) == "reservar" else -1
            peak[cid] = max(peak[cid], net[cid])
    # Reservas menos liberaciones registradas = cupo ocupado al final, curso por curso
    assert all(net[cid] == c.inscritos for cid, c in courses.items())
    # Ningún curso pasa de su cupo y los que dieron CupoAgotado llegaron a llenarse
    assert all(peak[cid] <= c.cupo for cid, c in courses.items())
    agotados = {int(re.match(r"^/api/materias/cursos/(\d+)/", l["path"]).group(1)) for l in lines
                if l["service"] == "materias" and l["error_type"] == "CupoAgotado"}
    assert agotados
    assert all(peak[cid] == courses[cid].cupo for cid in agotados)
    # La demanda de los más pedidos supera sus cupos
    assert sim.diag["demanda_top_esperada"] > sim.diag["cupos_top"]


def test_apertura_peak_and_repunte(semestre):
    _sim, lines = semestre
    posts = [l for l in lines if is_post_insc(l)]
    per_min = Counter(cot(l).strftime("%m-%d %H:%M") for l in posts)
    window = sum(n for m, n in per_min.items() if "02-09" <= m[:5] <= "02-13")
    peak_min, peak = max(per_min.items(), key=lambda kv: kv[1])
    assert peak_min.startswith("02-09 08:")                     # el pico es la apertura
    assert peak >= 20 * window / (5 * 1440)                     # muy por encima del promedio de la ventana
    ok = [cot(l) for l in posts if l["status"] == 201 and "02-09" <= l["_md"] <= "02-13"]
    first3h = sum(1 for t in ok if t.strftime("%m-%d") == "02-09" and 8 <= t.hour < 11)
    assert first3h >= 0.5 * len(ok)                             # las 2-3 primeras horas concentran la mayoría
    d12 = sum(1 for l in posts if l["_md"] == "02-12" and 14 <= cot(l).hour < 18)
    d13 = sum(1 for l in posts if l["_md"] == "02-13" and 14 <= cot(l).hour < 18)
    assert d13 > max(2 * d12, 3)                                # repunte del último día por la tarde


def test_each_epoch_behaves_differently(semestre):
    _sim, lines = semestre
    gw_lines = [l for l in lines if l["service"] == "gateway"]
    per_day = Counter(cot(l).date() for l in gw_lines)
    by_epoch = defaultdict(list)
    for d, n in per_day.items():
        by_epoch[gs.epoch_of(d)].append((d, n))
    avg = {e: sum(n for _, n in v) / len(v) for e, v in by_epoch.items()}
    clases_week = [n for d, n in by_epoch["clases"] if d.weekday() < 5]
    clases_wend = [n for d, n in by_epoch["clases"] if d.weekday() >= 5]
    assert sum(clases_wend) / len(clases_wend) < 0.6 * sum(clases_week) / len(clases_week)
    assert avg["semana_santa"] < 0.3 * avg["clases"]
    assert avg["parciales"] > 1.5 * avg["clases"]
    assert avg["inscripcion"] > avg["clases"]
    july = sorted(by_epoch["cierre"])
    assert sum(n for _, n in july[:7]) > 2 * sum(n for _, n in july[-7:])     # caída progresiva
    night = sum(1 for l in gw_lines if cot(l).hour < 6)
    assert night < 0.03 * len(gw_lines)                                       # casi nada de 0 a 6 h

    def share(epoca, pred):
        sel = [l for l in gw_lines if l["_epoca"] == epoca]
        return sum(1 for l in sel if pred(l)) / len(sel)
    notas = lambda l: l["method"] == "POST" and l["path"].endswith("/notas")
    ver = lambda l: l["method"] == "GET" and re.fullmatch(r"/api/inscripciones/[0-9a-f]{24}", l["path"])
    pdf = lambda l: l["path"].endswith("/contenido-tematico")
    cancel = lambda l: l["method"] == "DELETE"
    hist = lambda l: l["path"].endswith("/historial")
    assert share("parciales", notas) > 2 * share("clases", notas)
    assert share("parciales", ver) > 1.5 * share("clases", ver)
    assert share("parciales", pdf) > share("clases", pdf)
    assert share("adicion", cancel) > 5 * share("clases", cancel)
    assert share("cierre", hist) > 0 and share("clases", hist) == 0


def test_peak_effects_latency_errors_replicas_and_cache(semestre):
    _sim, lines = semestre

    def p95(vals):
        vals = sorted(vals)
        return vals[int(0.95 * (len(vals) - 1))]
    peak = [l for l in lines if l["service"] == "gateway" and l["_md"] == "02-09"
            and cot(l).hour == 8]
    clases = [l for l in lines if l["service"] == "gateway" and l["_epoca"] == "clases"]
    assert p95([l["latency_ms"] for l in peak]) > 3 * p95([l["latency_ms"] for l in clases])
    s5xx = [l for l in lines if is_post_insc(l) and l["status"] in (502, 503)]
    assert s5xx and sum(1 for l in s5xx if l["_md"] == "02-09") >= 0.7 * len(s5xx)
    assert {l["error_type"] for l in s5xx} <= {"ServicioNoDisponible", "ModuloNoDisponible"}
    # Arquitectura actual sin autoescalado: las mismas réplicas en la apertura que en clases
    inst = lambda svc, md: {l["instance"] for l in lines if l["service"] == svc and l["_md"] == md}
    for svc in ("gateway", "inscripciones"):
        n = gs.PARAMS["replicas"][svc]
        assert len(inst(svc, "02-09")) == n and len(inst(svc, "04-15")) == n
    # Caché del gateway: un GET de catálogo que no baja a Materias (HIT) es más rápido
    traces_materias = {l["trace_id"] for l in lines if l["service"] == "materias"}
    cat = [l for l in clases if l["method"] == "GET" and l["path"] == "/api/materias/cursos"]
    hit = [l["latency_ms"] for l in cat if l["trace_id"] not in traces_materias]
    miss = [l["latency_ms"] for l in cat if l["trace_id"] in traces_materias]
    assert hit and miss and sorted(hit)[len(hit) // 2] < sorted(miss)[len(miss) // 2]


def test_raw_dir_must_be_empty(tmp_path, capsys):
    run(tmp_path, 1)
    assert gs.main(["--root", str(tmp_path), "--start", "2026-02-01", "--days", "1", "--seed", "1",
                    "--scale", str(SCALE)]) == 2


def test_capacity_is_replicas_times_capacity_per_replica():
    cap = gs.capacidad_efectiva(gs.PARAMS, 1.0)
    for svc in gs.SERVICES:
        assert cap[svc] == gs.PARAMS["replicas"][svc] * gs.PARAMS["capacidad_por_replica_por_min"][svc]
    assert gs.PARAMS["replicas"]["inscripciones"] == 1 and gs.PARAMS["replicas"]["gateway"] == 2
    sim = gs.Semester("no-se-usa", date(2026, 2, 1), 1, 3000, 1, 0.5)
    assert sim.cap["inscripciones"] == 0.5 * cap["inscripciones"]
    assert sim.world.instances["inscripciones"] == gs.instance_names("inscripciones", 1)


def test_some_students_enroll_without_browsing_the_catalog_first(semestre):
    """El 8-15 % de las sesiones no pasa por el catálogo: algunos se inscriben sin consultarlo antes."""
    assert 0.08 <= gs.PARAMS["sesiones_sin_catalogo"] <= 0.15
    _sim, lines = semestre
    first_ok, browsed = {}, defaultdict(list)
    for l in sorted((l for l in lines if l["service"] == "gateway" and l["role"] == "ESTUDIANTE"), key=lambda l: l["ts"]):
        if is_post_insc(l) and l["status"] == 201:
            first_ok.setdefault(l["user_id"], l["ts"])
        elif l["method"] == "GET" and l["status"] < 400 and (
                l["path"].startswith("/api/materias") or l["path"].startswith("/api/cursos")):
            browsed[l["user_id"]].append(l["ts"])
    directos = [u for u, t in first_ok.items() if not any(b < t for b in browsed[u])]
    assert first_ok and 0 < len(directos) < 0.3 * len(first_ok)
