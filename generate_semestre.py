#!/usr/bin/env python3
"""Simulador de un semestre completo (paso 7, sección 10 de docs/guia_datalake.pdf).

Genera RAW .jsonl en <root>/raw con el MISMO formato y camino que las peticiones
reales (luego se corre collector.py; nunca se escribe Parquet). Reutiliza de
generate_requests.py la población (World, Student, Course, User), el catálogo de
acciones con su traza (Call / render / ACTIONS) y la escritura por hora (RawWriter).

Lo nuevo:
  * PARAMS ........ tabla de parámetros: población, cupos, calendario académico
                    (en hora de Colombia, UTC-5), perfil horario y semanal, sesiones
                    por semana y mezcla de peticiones por época y rol, capacidad.
  * Carga ......... por minuto y servicio: la latencia sube con la carga del minuto
                    anterior (latencia = base * (1 + k * carga/capacidad) * ruido) y, por
                    encima del umbral, aparecen 503 en inscripciones y 502 en el
                    gateway. Representa la arquitectura ACTUAL, sin autoescalado:
                    réplicas fijas y capacidad = réplicas × capacidad por réplica.
  * Cupos ......... el 201 o el 409 CupoAgotado salen del estado de cada curso
                    (inscribir descuenta, cancelar libera).
  * Día por día ... se planifican, simulan y escriben las sesiones de un día y se
                    libera la memoria: nunca se acumula el semestre.

Uso:
  python generate_semestre.py --root datalake_sim --start 2026-02-01 --days 181 \\
      --students 3000 --seed 42 [--scale 1.0]
"""
from __future__ import annotations

import argparse
import heapq
import math
import random
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import generate_requests as gr
from generate_requests import Call, Course, Student, User, World, gw

COT = timezone(timedelta(hours=-5))   # Colombia, sin horario de verano

# ---------------------------------------------------------------------------
# Parámetros (ver SUPUESTOS.md para el porqué de cada uno)
# ---------------------------------------------------------------------------
MEZCLA_CLASES_EST = {
    "listar_materias": 1, "ver_curso": 2, "mis_inscripciones": 2, "ver_inscripcion": 1.5,
    "detalle_estudiante": 1.5, "descargar_pdf": 2.5, "cancelar": 0.05,
    "token_expirado": 0.1, "estudiante_escritura_prohibida": 0.05, "modulo_caido": 0.02,
}
MEZCLA_DOCENTE_BASE = {"detalle_curso_propio": 3, "lista_inscritos": 2, "listar_cursos": 1}
MEZCLA_ADMIN_CLASES = {"buscar_estudiantes": 3, "subir_foto": 2, "crear_documento": 1,
                       "detalle_estudiante": 2, "crear_materia_grande": 0.02}

PARAMS = {
    "periodo": "2026-1",
    "poblacion": {"estudiantes": 3000, "docentes": 120, "admins": 10, "cursos": 150,
                  "materias": 60, "programas": 8, "inscripciones_objetivo": (3, 5),
                  "estudiantes_inactivos": 0.03},
    # Popularidad Zipf; los 20 más pedidos tienen pocos cupos frente a su demanda
    "cursos": {"zipf": 0.7, "top_n": 20, "cupo_top": (50, 80), "cupo_resto": (65, 120)},
    # Peso por hora en hora de COLOMBIA (0..23): casi nada de 0 a 6, picos 10 h y 20 h
    "hora_colombia": [0.05, 0.03, 0.02, 0.02, 0.02, 0.05, 0.3, 1.0, 2.0, 3.0, 3.2, 2.6,
                      1.6, 1.4, 2.0, 2.4, 2.2, 1.8, 2.0, 3.0, 3.4, 2.8, 1.4, 0.4],
    # Lunes..domingo
    "dia_semana": [1.0, 1.0, 1.0, 1.0, 0.9, 0.35, 0.3],
    # Calendario (MM-DD, inclusive). Gana la primera regla que coincide.
    "calendario": [
        ("03-30", "04-05", "semana_santa"),
        ("03-23", "03-27", "parciales"), ("05-04", "05-08", "parciales"), ("06-15", "06-19", "parciales"),
        ("02-01", "02-08", "preinicio"),
        ("02-09", "02-15", "inscripcion"),
        ("02-16", "02-27", "adicion"),
        ("07-01", "07-31", "cierre"),
        ("02-28", "06-30", "clases"),
    ],
    "apertura": {"fecha": "02-09", "hora": 8, "participacion": 0.85, "rapidos": 0.5,
                 "tau_rapidos_min": 4, "tau_resto_min": 45, "max_horas": 3},
    "repunte": {"fecha": "02-13", "desde_hora": 14, "hasta_hora": 18, "participacion": 0.6},
    # Arquitectura ACTUAL, sin autoescalado: réplicas fijas todo el semestre.
    # Capacidad efectiva de un servicio = réplicas × capacidad por réplica (× escala).
    "replicas": {"gateway": 2, "auth": 1, "estudiantes": 1, "materias": 2, "inscripciones": 1},
    "capacidad_por_replica_por_min": {"gateway": 1500, "auth": 900, "estudiantes": 1500,
                                      "materias": 1000, "inscripciones": 700},
    "carga": {"k_latencia": 1.5, "ruido_sigma": 0.08,
              "p503_base": 0.002, "umbral_503": 1.0, "pendiente_503": 0.3, "max_503": 0.4,
              "umbral_502": 1.3, "pendiente_502": 0.08, "max_502": 0.1},
    # Sesiones que no pasan por el catálogo (entran directo a sus inscripciones, notas...)
    "sesiones_sin_catalogo": 0.12,
    "epocas": {
        "preinicio": {
            "sesiones_semana": {"ESTUDIANTE": 1.2, "DOCENTE": 1, "ADMIN": 8},
            "acciones": (2, 5),
            "mezcla": {
                "ESTUDIANTE": {"listar_materias": 3, "listar_cursos": 4, "ver_curso": 4, "detalle_curso": 2,
                               "detalle_estudiante": 1, "descargar_pdf": 0.5, "token_expirado": 0.1,
                               "estudiante_escritura_prohibida": 0.1},
                "DOCENTE": MEZCLA_DOCENTE_BASE,
                "ADMIN": {"crear_estudiante": 3, "crear_documento": 2, "subir_foto": 2,
                          "actualizar_curso": 2, "buscar_estudiantes": 2, "listar_cursos": 1},
            }},
        "inscripcion": {
            "sesiones_semana": {"ESTUDIANTE": 3, "DOCENTE": 1, "ADMIN": 8},
            "acciones": (2, 6),
            "mezcla": {
                "ESTUDIANTE": {"listar_cursos": 3, "ver_curso": 3, "detalle_curso": 1.5,
                               "mis_inscripciones": 3, "inscribir": 5, "token_expirado": 0.1},
                "DOCENTE": MEZCLA_DOCENTE_BASE,
                "ADMIN": {"inscribir_por_estudiante": 3, "cancelar": 1, "buscar_estudiantes": 2,
                          "detalle_curso": 2, "actualizar_curso": 1},
            }},
        "adicion": {
            "sesiones_semana": {"ESTUDIANTE": 2.5, "DOCENTE": 1.5, "ADMIN": 8},
            "acciones": (2, 6),
            "mezcla": {
                "ESTUDIANTE": {"mis_inscripciones": 3, "listar_cursos": 2, "ver_curso": 2,
                               "detalle_estudiante": 1, "cancelar": 0.5, "cambio": 0.6, "inscribir": 2,
                               "token_expirado": 0.1},
                "DOCENTE": MEZCLA_DOCENTE_BASE,
                "ADMIN": {"inscribir_por_estudiante": 2, "cancelar": 1.5, "buscar_estudiantes": 2,
                          "detalle_curso": 1},
            }},
        "clases": {
            "sesiones_semana": {"ESTUDIANTE": 2.0, "DOCENTE": 2, "ADMIN": 8},
            "acciones": (2, 6),
            "mezcla": {"ESTUDIANTE": MEZCLA_CLASES_EST,
                       "DOCENTE": {**MEZCLA_DOCENTE_BASE, "registrar_nota_docente": 1},
                       "ADMIN": MEZCLA_ADMIN_CLASES}},
        "parciales": {
            "sesiones_semana": {"ESTUDIANTE": 4.0, "DOCENTE": 5, "ADMIN": 8},
            "acciones": (3, 7),
            "mezcla": {
                "ESTUDIANTE": {"ver_inscripcion": 4, "mis_inscripciones": 3, "detalle_estudiante": 3,
                               "descargar_pdf": 4, "ver_curso": 1, "token_expirado": 0.1},
                "DOCENTE": {"registrar_nota_docente": 6, "lista_inscritos": 2, "detalle_curso_propio": 1},
                "ADMIN": MEZCLA_ADMIN_CLASES,
            }},
        "semana_santa": {
            "sesiones_semana": {"ESTUDIANTE": 0.3, "DOCENTE": 0.2, "ADMIN": 1},
            "acciones": (1, 4),
            "mezcla": {"ESTUDIANTE": MEZCLA_CLASES_EST, "DOCENTE": MEZCLA_DOCENTE_BASE,
                       "ADMIN": MEZCLA_ADMIN_CLASES}},
        "cierre": {
            "sesiones_semana": {"ESTUDIANTE": 2.0, "DOCENTE": 4, "ADMIN": 8},
            "acciones": (2, 5),
            "caida_progresiva": 0.85,   # el 31 de julio queda el 15 % del tráfico del 1
            "mezcla": {
                "ESTUDIANTE": {"ver_inscripcion": 4, "mis_inscripciones": 3, "detalle_estudiante": 2,
                               "descargar_pdf": 0.5},
                "DOCENTE": {"nota_final": 5, "historial": 3, "lista_inscritos": 1},
                "ADMIN": {"historial": 2, "buscar_estudiantes": 2, "detalle_estudiante": 2},
            }},
        "fuera": {   # días fuera del calendario (si --days pasa del 31 de julio)
            "sesiones_semana": {"ESTUDIANTE": 0.2, "DOCENTE": 0.2, "ADMIN": 1},
            "acciones": (1, 3),
            "mezcla": {"ESTUDIANTE": MEZCLA_CLASES_EST, "DOCENTE": MEZCLA_DOCENTE_BASE,
                       "ADMIN": MEZCLA_ADMIN_CLASES}},
    },
}

SERVICES = ("gateway", "auth", "estudiantes", "materias", "inscripciones")
# Acciones que consultan el catálogo (GET de /api/materias* o /api/cursos* en el gateway)
CATALOGO = {"listar_materias", "listar_cursos", "ver_curso", "detalle_curso", "descargar_pdf",
            "detalle_curso_propio"}
OCTETO = {"gateway": 1, "auth": 2, "estudiantes": 3, "materias": 4, "inscripciones": 5}


def instance_names(service: str, n: int) -> list[str]:
    """Nombres de las réplicas (HOSTNAME en EC2). Reusa los de generate_requests si alcanzan."""
    base = gr.INSTANCES.get(service, [])
    if len(base) >= n:
        return base[:n]
    return [f"ip-10-0-{k}-{OCTETO.get(service, 9)}{k}" for k in range(1, n + 1)]


def capacidad_efectiva(params=PARAMS, scale: float = 1.0) -> dict:
    return {s: params["replicas"][s] * params["capacidad_por_replica_por_min"][s] * scale for s in SERVICES}


def epoch_of(d: date, params=PARAMS) -> str:
    md = d.strftime("%m-%d")
    for desde, hasta, name in params["calendario"]:
        if desde <= md <= hasta:
            return name
    return "fuera"


def epoch_multiplier(d: date, epoca: str, params=PARAMS) -> float:
    caida = params["epocas"][epoca].get("caida_progresiva")
    if not caida:
        return 1.0
    return 1.0 - caida * (d.day - 1) / 30


def cot_to_utc(d: date, hours: float) -> float:
    """Segundos epoch de d a las `hours` (hora de Colombia)."""
    return datetime(d.year, d.month, d.day, tzinfo=COT).timestamp() + hours * 3600


# ---------------------------------------------------------------------------
# Población
# ---------------------------------------------------------------------------
@dataclass
class SemesterState:
    kind: dict = field(default_factory=dict)              # user_id -> ESTUDIANTE | DOCENTE | ADMIN
    docente_courses: dict = field(default_factory=dict)   # user_id -> [Course]
    target: dict = field(default_factory=dict)            # student_id -> inscripciones deseadas
    gave_up: set = field(default_factory=set)             # student_id que no puede inscribirse


def build_population(rng: random.Random, students: int, scale: float, params=PARAMS):
    P = params["poblacion"]
    C = params["cursos"]
    n_est = max(20, round(students * scale))
    n_doc = max(3, round(P["docentes"] * scale))
    n_adm = max(1, round(P["admins"] * scale))
    n_cur = max(10, round(P["cursos"] * scale))
    n_mat = max(5, round(P["materias"] * scale))
    top_n = max(2, round(C["top_n"] * scale))
    # Si el mínimo de cursos pesa (escala chica), se achican los cupos para conservar
    # la relación oferta/demanda de la escala completa
    cupo_factor = min(1.0, P["cursos"] * scale / n_cur)

    programas = [f"{rng.getrandbits(96):024x}" for _ in range(P["programas"])]
    materias = list(range(1, n_mat + 1))
    docentes = list(range(1, n_doc + 1))
    ids = list(range(1, n_cur + 1))
    rng.shuffle(ids)
    courses = []
    for rank, cid in enumerate(ids, 1):
        lo, hi = C["cupo_top"] if rank <= top_n else C["cupo_resto"]
        courses.append(Course(id=cid, materia_id=rng.choice(materias),
                              docente_id=docentes[(rank - 1) % n_doc],
                              cupo=max(1, round(rng.randint(lo, hi) * cupo_factor)),
                              popularity=1.0 / rank ** C["zipf"],
                              estado="INACTIVO" if rank == n_cur else "ACTIVO"))
    studs = [Student(id=f"{rng.getrandbits(96):024x}", programa_id=rng.choice(programas),
                     estado="INACTIVO" if rng.random() < P["estudiantes_inactivos"] else "ACTIVO")
             for _ in range(n_est)]
    st = SemesterState()
    users = []
    for i, s in enumerate(studs):
        u = User(user_id=str(100000 + i), role="ESTUDIANTE", student=s)
        users.append(u)
        st.kind[u.user_id] = "ESTUDIANTE"
        st.target[s.id] = rng.randint(*P["inscripciones_objetivo"])
    by_doc = defaultdict(list)
    for c in courses:
        by_doc[c.docente_id].append(c)
    for j, did in enumerate(docentes):
        # Autenticación solo tiene ADMIN y ESTUDIANTE: los docentes entran como ADMIN
        u = User(user_id=str(500000 + j), role="ADMIN")
        users.append(u)
        st.kind[u.user_id] = "DOCENTE"
        st.docente_courses[u.user_id] = by_doc[did]
    for k in range(n_adm):
        u = User(user_id=str(900000 + k), role="ADMIN")
        users.append(u)
        st.kind[u.user_id] = "ADMIN"
    world = World(rng, programas, materias, docentes, courses, studs, users, periodo=params["periodo"])
    world.p_unavailable = params["carga"]["p503_base"]
    diag = {
        "estudiantes": n_est, "docentes": n_doc, "admins": n_adm, "cursos": n_cur,
        "cupos_total": sum(c.cupo for c in courses),
        "demanda_total": sum(st.target.values()),
        "cupos_top": sum(c.cupo for c in courses[:top_n]),
        "top_n": top_n,
    }
    share = sum(c.popularity for c in courses[:top_n]) / sum(c.popularity for c in courses)
    diag["demanda_top_esperada"] = round(diag["demanda_total"] * share)
    return world, st, diag


# ---------------------------------------------------------------------------
# Simulador
# ---------------------------------------------------------------------------
class Semester:
    def __init__(self, root, start: date, days: int, students: int, seed: int, scale: float = 1.0,
                 params=PARAMS):
        self.root = Path(root)
        self.start, self.days, self.scale, self.params = start, days, scale, params
        self.rng = random.Random(seed)
        self.world, self.st, self.diag = build_population(self.rng, students, scale, params)
        self.cap = capacidad_efectiva(params, scale)
        self.counts: dict[int, dict] = {}
        self.p502 = 0.0
        self.posts_per_min: dict[int, int] = defaultdict(int)   # POST /api/inscripciones en el gateway
        # Réplicas fijas: el campo instance reparte la carga entre ellas, la capacidad ya las cuenta
        self.world.instances = {s: instance_names(s, params["replicas"][s]) for s in SERVICES}
        self.actions = {
            **gr.ACTIONS,
            "inscribir": self.act_inscribir_carga,
            "ver_inscripcion": self.act_ver_inscripcion,
            "descargar_pdf": self.act_descargar_pdf,
            "lista_inscritos": self.act_lista_inscritos,
            "detalle_curso_propio": self.act_detalle_curso_id,
            "registrar_nota_docente": self.act_nota,
            "historial": self.act_historial,
        }

    # -- acciones nuevas (misma forma de traza que el sistema real) ------------
    def _activas(self, s: Student | None):
        return [e for e in self.world.by_student[s.id] if e.estado == "activa"] if s else []

    def act_inscribir_carga(self, world, user, now=0.0, **kw):
        """Con el gateway saturado, parte de las inscripciones no llega al módulo (502)."""
        rng = world.rng
        if rng.random() < self.p502:
            s = kw.get("student") or rng.choice(world.students)
            c = kw.get("course") or world.pick_course()
            key = kw.get("key") or world.uuid()
            body = {"estudianteId": s.id, "cursoId": str(c.id), "periodo": world.periodo}
            return [gw("POST", "/api/inscripciones", 502, body=body, idem=key,
                       error_type="ModuloNoDisponible", wait_ms=rng.uniform(1000, 3000))], (key, s, c, 502)
        return gr.act_inscribir(world, user, now=now, **kw)

    def act_ver_inscripcion(self, world, user, now=0.0):
        """Consultar notas: GET /api/inscripciones/:id (trae notas e historial)."""
        mias = world.by_student[user.student.id] if user.student else []
        if not mias:
            return gr.act_mis_inscripciones(world, user, now)
        e = world.rng.choice(mias)
        path = f"/api/inscripciones/{e.id}"
        return [gw("GET", path, 200, [Call("inscripciones", "GET", path, 200)])]

    def act_descargar_pdf(self, world, user, now=0.0):
        """Contenido temático (PDF en S3): el gateway lo cachea como cualquier GET de Materias."""
        mias = self._activas(user.student)
        materia = world.rng.choice(mias).course.materia_id if mias else world.rng.choice(world.materias)
        return gr._cached_get(world, f"/api/materias/{materia}/contenido-tematico", None, now)

    def act_lista_inscritos(self, world, user, now=0.0, course=None):
        c = course or world.pick_course()
        q = f"cursoId={c.id}"
        return [gw("GET", "/api/inscripciones", 200,
                   [Call("inscripciones", "GET", "/api/inscripciones", 200, query=q)], query=q)]

    def act_detalle_curso_id(self, world, user, now=0.0, course=None):
        c = course or world.pick_course()
        inscritos = [e for e in world.by_course[c.id] if e.estado == "activa"]
        est = [Call("estudiantes", "GET", f"/api/estudiantes/{e.student.id}", 200) for e in inscritos[:3]]
        steps = [Call("materias", "GET", f"/api/materias/cursos/{c.id}", 200),
                 Call("materias", "GET", f"/api/materias/docentes/{c.docente_id}", 200),
                 Call("inscripciones", "GET", "/api/inscripciones", 200, query=f"cursoId={c.id}")]
        if est:
            steps.append(est)
        return [gw("GET", f"/api/cursos/{c.id}/detalle", 200, steps)]

    def _enrollment_of(self, world, course):
        pool = world.by_course[course.id] if course else world.enrollments.values()
        activas = [e for e in pool if e.estado == "activa"]
        return world.rng.choice(activas) if activas else None

    def act_nota(self, world, user, now=0.0, course=None, tipo=None):
        rng = world.rng
        e = self._enrollment_of(world, course)
        if e is None:
            return self.act_lista_inscritos(world, user, now, course)
        path = f"/api/inscripciones/{e.id}/notas"
        body = {"tipo": tipo or rng.choice(["parcial1", "parcial2", "parcial3"]),
                "valor": round(rng.uniform(1.0, 5.0), 1)}
        if rng.random() < 0.04:
            body["valor"] = 7.5
            inner = Call("inscripciones", "POST", path, 422, body=body, error_type="ValidacionFallida")
            return [gw("POST", path, 422, [inner], body=body, error_type="ValidacionFallida")]
        return gr.preflight(world, "POST", path) + [
            gw("POST", path, 201, [Call("inscripciones", "POST", path, 201, body=body)], body=body)]

    def act_historial(self, world, user, now=0.0, course=None):
        """Cierre: la inscripción pasa a aprobada/reprobada (conserva el cupo)."""
        e = self._enrollment_of(world, course)
        if e is None:
            return self.act_lista_inscritos(world, user, now, course)
        nuevo = "aprobada" if world.rng.random() < 0.8 else "reprobada"
        body = {"estadoAnterior": e.estado, "estadoNuevo": nuevo, "motivo": "cierre del semestre"}
        e.estado = nuevo
        path = f"/api/inscripciones/{e.id}/historial"
        return [gw("POST", path, 201, [Call("inscripciones", "POST", path, 201, body=body)], body=body)]

    # -- decisiones del cliente ------------------------------------------------
    def _needs(self, s: Student) -> bool:
        # Los estudiantes que crea una secretaría durante el semestre no traen objetivo
        return s.id not in self.st.gave_up and len(self._activas(s)) < self.st.target.get(s.id, 0)

    def _choose(self, s: Student, avoid=()):
        """Curso por popularidad, sin repetir los que ya tiene ni los recién llenos."""
        taken = {e.course.id for e in self._activas(s)} | set(avoid)
        c = self.world.pick_course()
        for _ in range(12):
            if c.id not in taken:
                break
            c = self.world.pick_course()
        return c

    def flujo_inscribir(self, s: Student, fast: bool):
        """Intento de inscripción y reacción a la respuesta (otro curso si se agotó el
        cupo, reintento con la misma Idempotency-Key tras 502/503, doble clic)."""
        rng = self.world.rng
        c, key, full = self._choose(s), None, []
        wait = rng.uniform(1, 6) if fast else gr._think(rng)
        for _ in range(5):
            kw = {"student": s, "course": c}
            if key:
                kw["key"] = key
            status, info = yield (wait, "inscribir", kw)
            used_key, _s, c, _ = info
            if status == 201:
                if rng.random() < 0.04:   # doble clic: misma clave, misma respuesta
                    yield (rng.uniform(0.2, 1.5), "inscribir", {"student": s, "course": c, "key": used_key})
                return
            if status == 409 and c.inscritos >= c.cupo and rng.random() < 0.8:
                full.append(c.id)
                c, key = self._choose(s, full), None
                wait = rng.uniform(2, 8) if fast else rng.uniform(5, 30)
                continue
            if status in (502, 503) and rng.random() < 0.85:
                key = used_key
                wait = rng.uniform(2, 8)
                continue
            if status == 422 and s.estado != "ACTIVO":
                self.st.gave_up.add(s.id)
            return

    def do(self, user: User, action: str):
        rng = self.world.rng
        kind = self.st.kind[user.user_id]
        s = user.student
        if action == "inscribir":
            if s and self._needs(s):
                yield from self.flujo_inscribir(s, fast=False)
            else:
                yield (gr._think(rng), "mis_inscripciones", {})
        elif action == "inscribir_por_estudiante":
            for _ in range(5):
                cand = rng.choice(self.world.students)
                if self._needs(cand):
                    yield from self.flujo_inscribir(cand, fast=False)
                    return
            yield (gr._think(rng), "buscar_estudiantes", {})
        elif action == "cambio":
            if self._activas(s):
                yield (gr._think(rng), "cancelar", {})
                yield from self.flujo_inscribir(s, fast=False)
            else:
                yield (gr._think(rng), "mis_inscripciones", {})
        elif action == "cancelar" and kind == "ESTUDIANTE" and not self._activas(s):
            yield (gr._think(rng), "mis_inscripciones", {})
        elif action in ("detalle_curso_propio", "lista_inscritos", "registrar_nota_docente",
                        "nota_final", "historial"):
            cursos = self.st.docente_courses.get(user.user_id) or []
            course = rng.choice(cursos) if cursos else None
            if action == "nota_final":
                yield (gr._think(rng), "registrar_nota_docente", {"course": course, "tipo": "final"})
            else:
                yield (gr._think(rng), action, {"course": course})
        else:
            yield (gr._think(rng), action, {})

    def session(self, user: User, epoca: str, kind: str = "normal"):
        rng = self.world.rng
        yield from gr._login(rng)
        sin_catalogo = rng.random() < self.params["sesiones_sin_catalogo"]
        if kind in ("apertura", "repunte"):
            s = user.student
            if not sin_catalogo:   # algunos van directo a inscribirse
                yield (gr._think(rng) / 4, "listar_cursos", {})
            for _ in range(self.st.target.get(s.id, 0) + 3):
                if not self._needs(s):
                    break
                yield from self.flujo_inscribir(s, fast=True)
            yield (gr._think(rng), "mis_inscripciones", {})
            return
        E = self.params["epocas"][epoca]
        mix = list(E["mezcla"][self.st.kind[user.user_id]].items())
        if sin_catalogo:   # entra directo a sus inscripciones, notas, etc.
            mix = [(a, w) for a, w in mix if a not in CATALOGO] or [("mis_inscripciones", 1)]
        for _ in range(rng.randint(*E["acciones"])):
            yield from self.do(user, gr._weighted(rng, mix))

    # -- planificación de un día -----------------------------------------------
    def plan_day(self, d: date):
        rng = self.world.rng
        P = self.params
        epoca = epoch_of(d, P)
        mult = epoch_multiplier(d, epoca, P)
        wday = P["dia_semana"][d.weekday()] / sum(P["dia_semana"])
        hours = range(24)
        plans = []
        ap, rep = P["apertura"], P["repunte"]
        is_apertura = d.strftime("%m-%d") == ap["fecha"]
        is_repunte = d.strftime("%m-%d") == rep["fecha"]
        for user in self.world.users:
            kind = self.st.kind[user.user_id]
            if kind == "ESTUDIANTE" and is_apertura and rng.random() < ap["participacion"]:
                tau = ap["tau_rapidos_min"] if rng.random() < ap["rapidos"] else ap["tau_resto_min"]
                off = rng.expovariate(1 / tau)
                while off > ap["max_horas"] * 60:
                    off = rng.expovariate(1 / tau)
                plans.append((cot_to_utc(d, ap["hora"]) + off * 60, user,
                              self.session(user, epoca, "apertura")))
            if (kind == "ESTUDIANTE" and is_repunte and self._needs(user.student)
                    and rng.random() < rep["participacion"]):
                h = rng.uniform(rep["desde_hora"], rep["hasta_hora"])
                plans.append((cot_to_utc(d, h), user, self.session(user, epoca, "repunte")))
            lam = P["epocas"][epoca]["sesiones_semana"][kind] * wday * mult
            for _ in range(gr._poisson(rng, lam)):
                h = rng.choices(hours, weights=P["hora_colombia"], k=1)[0] + rng.random()
                plans.append((cot_to_utc(d, h), user, self.session(user, epoca)))
        return epoca, plans

    # -- carga del minuto ------------------------------------------------------
    def _apply_load(self, now: float):
        C = self.params["carga"]
        rng = self.world.rng
        prev = self.counts.get(int(now // 60) - 1, {})
        ratio = {s: prev.get(s, 0) / self.cap[s] for s in SERVICES}
        noise = rng.lognormvariate(0, C["ruido_sigma"])
        self.world.load_factor = {s: (1 + C["k_latencia"] * r) * noise for s, r in ratio.items()}
        r_ins, r_gw = ratio["inscripciones"], ratio["gateway"]
        self.world.p_unavailable = (min(C["max_503"], C["p503_base"] + C["pendiente_503"] * (r_ins - C["umbral_503"]))
                                    if r_ins > C["umbral_503"] else C["p503_base"])
        self.p502 = (min(C["max_502"], C["pendiente_502"] * (r_gw - C["umbral_502"]))
                     if r_gw > C["umbral_502"] else 0.0)

    def _count(self, now: float, lines):
        m = int(now // 60)
        bucket = self.counts.get(m)
        if bucket is None:
            for old in [k for k in self.counts if k < m - 2]:
                del self.counts[old]
            bucket = self.counts[m] = defaultdict(int)
        for line in lines:
            bucket[line["service"]] += 1
            if (line["service"] == "gateway" and line["method"] == "POST"
                    and line["path"] == "/api/inscripciones"):
                self.posts_per_min[m] += 1

    def execute(self, user, action, kwargs, now, out):
        self._apply_load(now)
        result = self.actions[action](self.world, user, now=now, **kwargs)
        info = None
        if isinstance(result, tuple):
            result, info = result
        n0 = len(out)
        t, status = now, None
        for call in result:
            lines, end = gr.render(self.world, call, t, self.world.trace_id(), user)
            out.extend(lines)
            status = call.status
            t = end + self.world.rng.uniform(0.005, 0.03)
        self._count(now, out[n0:])
        return (status, info) if info is not None else status

    def simulate_day(self, d: date, plans) -> list[dict]:
        heap, seq = [], 0
        for t, user, gen in plans:
            step = next(gen, None)
            if step is not None:
                heapq.heappush(heap, (t + step[0], seq, user, gen, step))
                seq += 1
        lines: list[dict] = []
        limit = cot_to_utc(d, 24 + 3)   # las sesiones que pasan de medianoche terminan
        while heap:
            t, _, user, gen, (_, action, kwargs) = heapq.heappop(heap)
            if t >= limit:
                continue
            result = self.execute(user, action, kwargs, t, lines)
            try:
                step = gen.send(result)
            except StopIteration:
                continue
            heapq.heappush(heap, (t + 0.05 + step[0], seq, user, gen, step))
            seq += 1
        return lines

    # -- todo el semestre ------------------------------------------------------
    def run(self, out=sys.stdout, on_day=None) -> dict:
        """Simula y escribe día por día. on_day(fecha, líneas), si se pasa, recibe las
        líneas de cada día después de escribirlas (lo usan los tests)."""
        raw = self.root / "raw"
        raw.mkdir(parents=True, exist_ok=True)
        t0 = time.time()
        stats = {"lineas": 0, "por_servicio": defaultdict(int), "por_epoca": defaultdict(int),
                 "archivos": set(), "ruido": 0}
        for i in range(self.days):
            d = self.start + timedelta(days=i)
            epoca, plans = self.plan_day(d)
            lines = self.simulate_day(d, plans)
            writer = gr.RawWriter(raw, self.world.rng, noise_ratio=0.01)
            writer.add(lines)
            ws = writer.write(invalid=[])
            if on_day:
                on_day(d, lines)
            stats["lineas"] += len(lines)
            stats["ruido"] += ws["ruido"]
            stats["archivos"].update(writer.files)
            stats["por_epoca"][epoca] += len(lines)
            for line in lines:
                stats["por_servicio"][line["service"]] += 1
            if out and (i % 15 == 0 or i == self.days - 1 or len(lines) > 50_000):
                print(f"  {d} {epoca:<12} {len(lines):>8} líneas  (acumulado {stats['lineas']:>9}, "
                      f"{time.time() - t0:6.1f} s)", file=out, flush=True)
        stats["archivos"] = len(stats["archivos"])
        stats["segundos"] = round(time.time() - t0, 1)
        stats["bytes_raw"] = sum(f.stat().st_size for f in raw.iterdir() if f.is_file())
        if self.posts_per_min:
            m, n = max(self.posts_per_min.items(), key=lambda kv: (kv[1], -kv[0]))
            stats["pico_post_min"] = (datetime.fromtimestamp(m * 60, COT).strftime("%Y-%m-%d %H:%M"), n)
        return stats


MANIFEST = "simulacion.json"


def write_manifest(root, start: date, days: int, students: int, seed: int, scale: float,
                   params=PARAMS, nota: str | None = None) -> Path:
    """Deja en <root>/simulacion.json la semilla y los parámetros usados, para que
    export_agregados.py los ponga en metadata.json (nunca se escriben a mano)."""
    import json
    data = {"script": "generate_semestre.py", "start": start.isoformat(), "days": days,
            "students": students, "seed": seed, "scale": scale,
            "generado_en": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "params": json.loads(json.dumps(params))}
    if nota:
        data["nota"] = nota
    path = Path(root) / MANIFEST
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    p = argparse.ArgumentParser(
        description="Simula un semestre (paso 7 de la guía): RAW .jsonl en <root>/raw con el formato "
                    "de los middlewares DLK, calendario académico, picos de inscripción y efecto de la "
                    "carga. Luego se corre collector.py. Supuestos en SUPUESTOS.md.",
        epilog="Ejemplo: python generate_semestre.py --root datalake_sim --start 2026-02-01 --days 181 "
               "--students 3000 --seed 42",
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake simulado (p. ej. datalake_sim)")
    p.add_argument("--start", required=True, type=date.fromisoformat, help="primer día AAAA-MM-DD (Colombia)")
    p.add_argument("--days", required=True, type=int, help="número de días (181 = 1 feb a 31 jul)")
    p.add_argument("--students", type=int, default=PARAMS["poblacion"]["estudiantes"],
                   help="estudiantes a escala 1.0 (por defecto 3000)")
    p.add_argument("--seed", required=True, type=int, help="semilla (misma semilla y parámetros = mismos RAW)")
    p.add_argument("--scale", type=float, default=1.0,
                   help="factor de volumen (0.05 para probar rápido). Escala población, cursos y "
                        "capacidad a la vez: mantiene la forma del tráfico y de los picos")
    args = p.parse_args(argv)
    raw = Path(args.root) / "raw"
    if raw.is_dir() and any(raw.iterdir()):
        print(f"{raw} ya tiene archivos: use una carpeta vacía (o corra collector.py antes) "
              "para no mezclar dos simulaciones.", file=sys.stderr)
        return 2
    sim = Semester(args.root, args.start, args.days, args.students, args.seed, args.scale)
    d = sim.diag
    print(f"Población: {d['estudiantes']} estudiantes, {d['docentes']} docentes (rol ADMIN), "
          f"{d['admins']} administradores, {d['cursos']} cursos")
    print(f"Cupos: {d['cupos_total']} en total para una demanda de {d['demanda_total']} inscripciones; "
          f"los {d['top_n']} cursos más pedidos tienen {d['cupos_top']} cupos para una demanda "
          f"esperada de ~{d['demanda_top_esperada']}")
    stats = sim.run()
    write_manifest(args.root, args.start, args.days, args.students, args.seed, args.scale)
    print(f"RAW generado en {raw}")
    print(f"  líneas: {stats['lineas']}  archivos: {stats['archivos']}  "
          f"tamaño: {stats['bytes_raw'] / 2**20:.1f} MB  tiempo: {stats['segundos']} s")
    print("  por servicio: " + ", ".join(f"{k}={v}" for k, v in sorted(stats["por_servicio"].items())))
    print("  por época: " + ", ".join(f"{k}={v}" for k, v in stats["por_epoca"].items()))
    if "pico_post_min" in stats:
        print(f"  pico: {stats['pico_post_min'][1]} POST /api/inscripciones por minuto el "
              f"{stats['pico_post_min'][0]} (hora Colombia)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
