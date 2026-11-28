"""Generador + colector + consultas de punta a punta."""
import hashlib
from datetime import date

import generate_requests
import queries


def test_generator_is_reproducible(tmp_path):
    def digest(root):
        h = hashlib.sha256()
        for f in sorted((root / "raw").iterdir()):
            h.update(f.name.encode() + f.read_bytes())
        return h.hexdigest()
    a, b = tmp_path / "a", tmp_path / "b"
    generate_requests.generate(a, date(2026, 11, 16), 1, seed=3, users=40)
    generate_requests.generate(b, date(2026, 11, 16), 1, seed=3, users=40)
    assert digest(a) == digest(b)


def test_generated_raw_has_expected_shape(generated_lake):
    _root, stats = generated_lake
    assert stats["lineas_invalidas"] == 2
    assert stats["options_descartadas"] > 0
    assert stats["lineas_ruido"] > 0


def test_q9_privacy_is_zero_on_generated_data(generated_lake):
    root, _ = generated_lake
    con = queries.connect(root)
    headers, rows = queries.run_query(con, "q9")
    assert len(rows) == 3
    assert all(r[1] == 0 for r in rows), rows
    cols = [c[0] for c in con.execute("DESCRIBE SELECT * FROM dlk").fetchall()]
    assert "user_id" not in cols and "user_hash" in cols


def test_trace_rebuilds_multi_service_enrollment(generated_lake):
    root, _ = generated_lake
    con = queries.connect(root)
    trace_id = con.execute("""
        SELECT trace_id FROM dlk WHERE service = 'gateway' AND method = 'POST'
          AND route = '/api/inscripciones' AND status = 201
          AND trace_id IN (SELECT trace_id FROM dlk WHERE route LIKE '%reservar-cupo')
        ORDER BY ts LIMIT 1""").fetchone()[0]
    headers, rows = queries.run_trace(con, trace_id)
    by = [dict(zip(headers, r)) for r in rows]
    assert by[0]["service"] == "gateway"                       # entra por el gateway
    assert {r["service"] for r in by} == {"gateway", "inscripciones", "estudiantes", "materias"}
    routes = {(r["service"], r["method"], r["route"]) for r in by}
    assert ("inscripciones", "POST", "/api/inscripciones") in routes
    assert ("estudiantes", "GET", "/api/estudiantes/:id") in routes
    assert ("materias", "GET", "/api/materias/cursos/:id") in routes
    assert ("materias", "POST", "/api/materias/cursos/:id/reservar-cupo") in routes
    assert [r["ts_utc"] for r in by] == sorted(r["ts_utc"] for r in by)


def test_all_queries_run(generated_lake):
    root, _ = generated_lake
    con = queries.connect(root)
    for name in queries.QUERIES:
        headers, rows = queries.run_query(con, name)
        assert headers
    _h, funnel = queries.run_query(con, "q3")
    assert funnel[0][1] >= funnel[1][1] >= funnel[2][1] > 0
    _h, q7 = queries.run_query(con, "q7")
    assert q7, "la apertura debería producir CupoAgotado"


def test_generated_roles_follow_gateway_policy(generated_lake):
    """ESTUDIANTE solo escribe en POST /api/inscripciones y DELETE /api/inscripciones/:id;
    cualquier otra escritura suya termina en 403 AccesoDenegado en el gateway."""
    root, _ = generated_lake
    con = queries.connect(root)
    rows = con.execute("""
        SELECT method, route, status, error_type FROM dlk
        WHERE service = 'gateway' AND role = 'ESTUDIANTE' AND method IN ('POST', 'PUT', 'PATCH', 'DELETE')
    """).fetchall()
    allowed = {("POST", "/api/inscripciones"), ("DELETE", "/api/inscripciones/:id")}
    assert any((m, r) in allowed and s < 400 for m, r, s, _ in rows), "el estudiante debería inscribirse"
    for method, route, status, error in rows:
        if (method, route) not in allowed:
            assert (status, error) == (403, "AccesoDenegado"), (method, route, status)


def test_student_only_cancels_own_enrollments():
    import random
    rng = random.Random(1)
    world = generate_requests.build_world(rng, n_users=20)
    student_user = next(u for u in world.users if u.role == "ESTUDIANTE")
    other = next(s for s in world.students if s is not student_user.student)
    for s in (student_user.student, other):
        e = generate_requests.Enrollment(world.hex24(), s, world.courses[0])
        world.enrollments[e.id] = e
    for _ in range(5):
        calls = generate_requests.act_cancelar(world, student_user)
        if not calls:
            break
        assert calls[-1].path.endswith(next(eid for eid, e in world.enrollments.items()
                                            if e.student is student_user.student))
    assert all(e.estado == "activa" for e in world.enrollments.values() if e.student is other)
