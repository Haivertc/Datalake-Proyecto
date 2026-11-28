#!/usr/bin/env python3
"""Genera RAW de ejemplo con el MISMO formato que los middlewares de los módulos.

Cada acción de un usuario produce la línea del gateway y las de los módulos
internos con el mismo trace_id (p. ej. POST /api/inscripciones -> inscripciones
+ GET estudiantes + GET curso + POST reservar-cupo en materias). Es reproducible
con --seed y está pensado como base del simulador del semestre:

  * Población ......... World / build_world(): programas, materias, docentes,
                        cursos (con cupo), estudiantes y usuarios (ADMIN / ESTUDIANTE).
  * Traza ............. Call + render(): árbol de llamadas -> líneas DLK con
                        tiempos coherentes (los hijos caen dentro del padre).
  * Catálogo .......... ACTIONS: nombre -> función(world, user) -> [Call, ...].
  * Sesiones .......... session_estudiante / session_admin: generadores que
                        deciden la siguiente acción según el resultado anterior.
                        Roles (política del Gateway): ESTUDIANTE puede POST
                        /api/inscripciones y DELETE /api/inscripciones/:id (las
                        suyas); el resto de escrituras es de ADMIN.
  * Motor ............. simulate(): ejecuta todas las sesiones en orden temporal
                        global (heap), así el cupo se consume en el orden real.
  * Escritura ......... RawWriter: un archivo <service>-<instance>-AAAAMMDD-HH.jsonl
                        por hora, mitad de líneas con prefijo "DLK " y mitad sin él,
                        ruido de morgan/Spring y exactamente 2 líneas inválidas.
"""
from __future__ import annotations

import argparse
import heapq
import itertools
import json
import math
import os
import random
import sys
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PERIODO = "2027-1"

# instance = HOSTNAME (en EC2: ip-10-0-x-y). Gateway y Materias con 2 réplicas.
INSTANCES = {
    "gateway": ["ip-10-0-1-11", "ip-10-0-2-12"],
    "auth": ["ip-10-0-1-21"],
    "estudiantes": ["ip-10-0-1-31"],
    "materias": ["ip-10-0-1-41", "ip-10-0-2-42"],
    "inscripciones": ["ip-10-0-1-51"],
}
# Trabajo propio de cada servicio (ms), sin contar las llamadas a otros
WORK_MS = {"gateway": (1, 4), "auth": (40, 90), "estudiantes": (3, 14),
           "materias": (4, 18), "inscripciones": (4, 16)}
JAVA = {"gateway", "materias"}

# Peso de cada hora UTC para iniciar sesiones (Colombia = UTC-5: picos 8-11 y 14-17 hora local)
HOUR_WEIGHTS = [1, 1, 0.5, 0.3, 0.2, 0.2, 0.3, 0.5, 1, 1.5, 2, 3,
                5, 8, 9, 8, 6, 5, 6, 8, 9, 7, 4, 2]

NOMBRES = ["Ana", "Luis", "María", "Carlos", "Laura", "Andrés", "Sofía", "Juan", "Valentina", "Diego"]
APELLIDOS = ["Gómez", "Rodríguez", "Pérez", "Martínez", "López", "Díaz", "Torres", "Ramírez"]
CIUDADES = ["Tunja", "Duitama", "Sogamoso", "Bogotá", "Chiquinquirá"]


# ---------------------------------------------------------------------------
# Población
# ---------------------------------------------------------------------------
@dataclass
class Student:
    id: str
    programa_id: str
    estado: str = "ACTIVO"


@dataclass
class Course:
    id: int
    materia_id: int
    docente_id: int
    cupo: int
    popularity: float
    inscritos: int = 0
    estado: str = "ACTIVO"


@dataclass
class User:
    user_id: str
    role: str                     # ADMIN | ESTUDIANTE
    student: Student | None = None
    token_ok: bool = False


@dataclass
class Enrollment:
    id: str
    student: Student
    course: Course
    estado: str = "activa"


@dataclass
class World:
    rng: random.Random
    programas: list[str]
    materias: list[int]
    docentes: list[int]
    courses: list[Course]
    students: list[Student]
    users: list[User]
    enrollments: dict[str, Enrollment] = field(default_factory=dict)
    by_pair: dict[tuple, Enrollment] = field(default_factory=dict)
    idem: dict[str, tuple] = field(default_factory=dict)   # key -> (student_id, course_id, status)
    cache_warm: dict[str, float] = field(default_factory=dict)
    # Índices (mismo orden de inserción que enrollments) para no recorrer todo
    by_student: dict[str, list] = field(default_factory=lambda: defaultdict(list))
    by_course: dict[int, list] = field(default_factory=lambda: defaultdict(list))
    # Ganchos para simuladores (generate_semestre.py); los valores por defecto
    # dejan este generador exactamente como estaba.
    periodo: str = PERIODO
    p_unavailable: float = 0.025          # prob. de 503 ServicioNoDisponible al inscribir
    load_factor: dict = field(default_factory=dict)   # service -> multiplicador de latencia
    instances: dict | None = None         # service -> réplicas activas (None = INSTANCES)
    _cum: dict = field(default_factory=dict)

    def add_enrollment(self, e: "Enrollment"):
        self.enrollments[e.id] = e
        self.by_pair[(e.student.id, e.course.id)] = e
        self.by_student[e.student.id].append(e)
        self.by_course[e.course.id].append(e)

    # -- utilidades de azar reproducibles --
    def hex24(self) -> str:
        return f"{self.rng.getrandbits(96):024x}"

    def trace_id(self) -> str:
        return f"{self.rng.getrandbits(64):016x}"

    def uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def pick_course(self, hot: float = 1.0) -> Course:
        """Curso según popularidad; hot > 1 concentra la demanda en los más pedidos."""
        cum = self._cum.get(hot)
        if cum is None:  # mismos pesos acumulados que choices(weights=...): mismo resultado
            cum = self._cum[hot] = list(itertools.accumulate(c.popularity ** hot for c in self.courses))
        return self.rng.choices(self.courses, cum_weights=cum, k=1)[0]


def build_world(rng: random.Random, n_users: int = 300, n_courses: int = 30,
                admin_ratio: float = 0.3) -> World:
    programas = [f"{rng.getrandbits(96):024x}" for _ in range(5)]
    materias = list(range(1, 21))
    docentes = list(range(1, 13))
    courses = []
    ids = list(range(1, n_courses + 1))
    rng.shuffle(ids)  # el curso más pedido no tiene por qué ser el id 1
    for rank, cid in enumerate(ids, 1):
        pop = 1.0 / (rank ** 1.1)                   # Zipf: pocos cursos muy pedidos
        cupo = rng.randint(18, 24) if rank <= 4 else rng.randint(25, 40)
        courses.append(Course(id=cid, materia_id=rng.choice(materias), docente_id=rng.choice(docentes),
                              cupo=cupo, popularity=pop,
                              estado="ACTIVO" if rank != n_courses else "INACTIVO"))
    students = [Student(id=f"{rng.getrandbits(96):024x}", programa_id=rng.choice(programas),
                        estado="INACTIVO" if rng.random() < 0.04 else "ACTIVO")
                for _ in range(max(n_users, 50))]
    users = []
    for i in range(n_users):
        role = "ADMIN" if rng.random() < admin_ratio else "ESTUDIANTE"
        users.append(User(user_id=str(1000 + i), role=role,
                          student=students[i] if role == "ESTUDIANTE" else None))
    return World(rng, programas, materias, docentes, courses, students, users)


# ---------------------------------------------------------------------------
# Trazas
# ---------------------------------------------------------------------------
@dataclass
class Call:
    """Una petición atendida por un servicio. steps = llamadas que hace a otros:
    cada elemento es una Call (en serie) o una lista de Call (en paralelo)."""
    service: str
    method: str
    path: str
    status: int
    query: str | None = None
    body: object = None
    error_type: str | None = None
    steps: list = field(default_factory=list)
    work: tuple | None = None          # ms de trabajo propio (None = WORK_MS)
    wait_ms: float = 0                 # espera extra (timeouts)
    anonymous: bool = False            # sin user_id/role (login en el gateway, token inválido)
    as_user: tuple | None = None       # (user_id, role) explícitos (auth en el login)
    idem: str | None = None


def render(world: World, call: Call, start: float, trace_id: str, user: User | None) -> tuple[list, float]:
    """Árbol de llamadas -> (líneas, fin). Tiempos en segundos epoch."""
    rng = world.rng
    lines = []
    t = start + rng.uniform(0.3, 1.5) / 1000
    for step in call.steps:
        group = step if isinstance(step, list) else [step]
        ends = []
        for child in group:
            cstart = t + rng.uniform(0.5, 2.0) / 1000
            child_lines, cend = render(world, child, cstart, trace_id, user)
            lines += child_lines
            ends.append(cend)
        t = max(ends) + rng.uniform(0.2, 1.0) / 1000
    lo, hi = call.work or WORK_MS[call.service]
    work = rng.uniform(lo, hi)
    if rng.random() < 0.04:                     # cola lenta
        work *= rng.uniform(3, 10)
    work *= world.load_factor.get(call.service, 1.0)   # carga del minuto (simulador del semestre)
    end = t + (work + call.wait_ms) / 1000
    if call.as_user is not None:
        uid, role = call.as_user
    elif call.anonymous or user is None:
        uid, role = None, None
    else:
        uid, role = user.user_id, user.role
    lines.insert(0, {
        "ts": iso_ms(start),
        "service": call.service,
        "instance": rng.choice((world.instances or INSTANCES)[call.service]),
        "trace_id": trace_id,
        "method": call.method,
        "path": call.path,
        "query": call.query,
        "status": call.status,
        "latency_ms": int(round((end - start) * 1000)),
        "user_id": uid,
        "role": role,
        "idempotency_key": call.idem,
        "error_type": call.error_type,
        "request_body": call.body,
    })
    return lines, end


def iso_ms(t: float) -> str:
    dt = datetime.fromtimestamp(t, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def gw(method, path, status, steps=(), **kw) -> Call:
    return Call("gateway", method, path, status, steps=list(steps), **kw)


# ---------------------------------------------------------------------------
# Catálogo de acciones: función(world, user, **kw) -> [Call, ...]
# (cada Call de primer nivel es una petición independiente con su propio trace_id)
# ---------------------------------------------------------------------------
def preflight(world: World, method: str, path: str) -> list[Call]:
    """Un navegador manda OPTIONS antes de POST/PUT/DELETE con JSON (CORS)."""
    if world.rng.random() < 0.35:
        return [gw("OPTIONS", path, 200, anonymous=True)]
    return []


def act_login(world: World, user: User, now=0.0, fail: bool = False) -> list[Call]:
    if fail:
        auth = Call("auth", "POST", "/api/auth/login", 401, body="<omitido>",
                    error_type="CredencialesInvalidas", anonymous=True)
        # El módulo responde {message} sin errorType: el gateway deja error_type en null
        return preflight(world, "POST", "/api/auth/login") + [
            gw("POST", "/api/auth/login", 401, [auth], body="<omitido>", anonymous=True)]
    auth = Call("auth", "POST", "/api/auth/login", 200, body="<omitido>",
                as_user=(user.user_id, user.role))
    user.token_ok = True
    return preflight(world, "POST", "/api/auth/login") + [
        gw("POST", "/api/auth/login", 200, [auth], body="<omitido>", anonymous=True)]


def _cached_get(world: World, path: str, query: str | None, now: float) -> list[Call]:
    """El gateway cachea los GET de Materias en Redis (TTL 120 s)."""
    key = f"{path}?{query}"
    if now - world.cache_warm.get(key, -1e18) < 120 and world.rng.random() < 0.9:
        return [gw("GET", path, 200, query=query, work=(0.5, 2.5))]
    world.cache_warm[key] = now
    return [gw("GET", path, 200, [Call("materias", "GET", path, 200, query=query)], query=query)]


def act_listar_materias(world, user, now=0.0):
    return _cached_get(world, "/api/materias", f"page=0&size={world.rng.choice([10, 20])}", now)


def act_listar_cursos(world, user, now=0.0):
    return _cached_get(world, "/api/materias/cursos", f"periodo={world.periodo}&estado=ACTIVO", now)


def act_ver_curso(world, user, now=0.0):
    c = world.pick_course()
    return _cached_get(world, f"/api/materias/cursos/{c.id}", None, now)


def act_detalle_curso(world, user, now=0.0):
    c = world.pick_course()
    inscritos = [e for e in world.by_course[c.id] if e.estado == "activa"]
    est = [Call("estudiantes", "GET", f"/api/estudiantes/{e.student.id}", 200) for e in inscritos[:3]]
    steps = [Call("materias", "GET", f"/api/materias/cursos/{c.id}", 200),
             Call("materias", "GET", f"/api/materias/docentes/{c.docente_id}", 200),
             Call("inscripciones", "GET", "/api/inscripciones", 200, query=f"cursoId={c.id}")]
    if est:
        steps.append(est)
    return [gw("GET", f"/api/cursos/{c.id}/detalle", 200, steps)]


def act_detalle_estudiante(world, user, now=0.0):
    s = user.student or world.rng.choice(world.students)
    mias = world.by_student[s.id][:4]
    steps = [Call("estudiantes", "GET", f"/api/estudiantes/{s.id}", 200),
             Call("inscripciones", "GET", "/api/inscripciones", 200, query=f"estudianteId={s.id}")]
    for e in mias:
        steps += [Call("materias", "GET", f"/api/materias/cursos/{e.course.id}", 200),
                  Call("materias", "GET", f"/api/materias/docentes/{e.course.docente_id}", 200)]
    return [gw("GET", f"/api/estudiantes/{s.id}/detalle", 200, steps)]


def act_mis_inscripciones(world, user, now=0.0):
    s = user.student or world.rng.choice(world.students)
    q = f"estudianteId={s.id}"
    return [gw("GET", "/api/inscripciones", 200,
               [Call("inscripciones", "GET", "/api/inscripciones", 200, query=q)], query=q)]


def act_buscar_estudiantes(world, user, now=0.0):
    """Búsqueda con filtros personales en la query: el colector debe redactarlos."""
    rng = world.rng
    q = f"ciudad={rng.choice(CIUDADES)}&nombre={rng.choice(NOMBRES)}&page=0"
    return [gw("GET", "/api/estudiantes", 200,
               [Call("estudiantes", "GET", "/api/estudiantes", 200, query=q)], query=q)]


def act_subir_foto(world, user, now=0.0):
    s = user.student or world.rng.choice(world.students)
    path = f"/api/estudiantes/{s.id}/fotografia"
    if world.rng.random() < 0.15:
        inner = Call("estudiantes", "POST", path, 422, body="<no-json>", error_type="FotografiaFormatoInvalido")
        return [gw("POST", path, 422, [inner], body="<no-json>", error_type="FotografiaFormatoInvalido")]
    inner = Call("estudiantes", "POST", path, 200, body="<no-json>", work=(60, 220))  # sube a S3
    return [gw("POST", path, 200, [inner], body="<no-json>")]


def act_token_expirado(world, user, now=0.0):
    user.token_ok = False
    return [gw("GET", "/api/materias/cursos", 401, query=f"periodo={world.periodo}",
               error_type="TokenInvalido", anonymous=True)]


def act_estudiante_escritura_prohibida(world, user, now=0.0):
    """Política del Gateway: un ESTUDIANTE puede POST /api/inscripciones y
    DELETE /api/inscripciones/:id; cualquier otra escritura es de ADMIN y el
    gateway responde 403 sin llegar al módulo."""
    rng = world.rng
    s = user.student
    mias = list(world.by_student[s.id])
    opciones = [
        ("PUT", f"/api/estudiantes/{s.id}", {"estado": "ACTIVO", "programa": s.programa_id}),
        ("POST", "/api/materias/cursos/" + str(world.pick_course().id) + "/reservar-cupo", None),
    ]
    if mias:
        e = rng.choice(mias)
        opciones.append(("POST", f"/api/inscripciones/{e.id}/notas", {"tipo": "final", "valor": 5.0}))
        opciones.append(("PUT", f"/api/inscripciones/{e.id}", {"estado": "aprobada"}))
    method, path, body = rng.choice(opciones)
    return [gw(method, path, 403, body=body, error_type="AccesoDenegado")]


def act_inscribir(world: World, user: User, now=0.0, hot=1.0, key=None, student=None, course=None,
                  avoid=None):
    """POST /api/inscripciones: idempotencia -> validar estudiante y curso (en
    paralelo) -> reservar cupo en Materias -> guardar."""
    rng = world.rng
    s = student or rng.choice(world.students)
    c = course or world.pick_course(hot)
    for _ in range(10):
        if course is not None or c.id != avoid:
            break
        c = world.pick_course(hot)
    key = key or world.uuid()
    body = {"estudianteId": s.id, "cursoId": str(c.id), "periodo": world.periodo}
    path = "/api/inscripciones"
    if rng.random() < 0.02:  # cuerpo incompleto
        body.pop("periodo")
        inner = Call("inscripciones", "POST", path, 422, body=body, idem=key, error_type="ValidacionFallida")
        return preflight(world, "POST", path) + [
            gw("POST", path, 422, [inner], body=body, idem=key, error_type="ValidacionFallida")], (key, s, c, 422)

    def answer(status, steps, error=None, wait=0.0):
        inner = Call("inscripciones", "POST", path, status, body=body, idem=key,
                     error_type=error, steps=steps, wait_ms=wait)
        return preflight(world, "POST", path) + [
            gw("POST", path, status, [inner], body=body, idem=key, error_type=error)]

    prev = world.idem.get(key)
    if prev is not None:
        if (prev[0], prev[1]) != (s.id, c.id):
            return answer(422, [], "IdempotencyKeyReutilizada"), (key, s, c, 422)
        if prev[2] == 201:   # reintento de algo que ya salió bien: se repite la respuesta
            return answer(201, []), (key, s, c, 201)

    get_est = Call("estudiantes", "GET", f"/api/estudiantes/{s.id}", 200)
    get_cur = Call("materias", "GET", f"/api/materias/cursos/{c.id}", 200)
    if rng.random() < world.p_unavailable:  # Materias no responde / sobrecarga: timeout
        return answer(503, [[get_est]], "ServicioNoDisponible", wait=rng.uniform(2500, 3000)), (key, s, c, 503)
    if s.estado != "ACTIVO":
        return answer(422, [[get_est, get_cur]], "EstudianteInactivo"), (key, s, c, 422)
    if c.estado != "ACTIVO":
        return answer(422, [[get_est, get_cur]], "CursoInactivo"), (key, s, c, 422)
    existing = world.by_pair.get((s.id, c.id))
    if existing and existing.estado == "activa":
        world.idem[key] = (s.id, c.id, 409)
        return answer(409, [[get_est, get_cur]], "InscripcionDuplicada"), (key, s, c, 409)
    if c.inscritos >= c.cupo:
        reservar = Call("materias", "POST", f"/api/materias/cursos/{c.id}/reservar-cupo", 409,
                        error_type="CupoAgotado")
        world.idem[key] = (s.id, c.id, 409)
        return answer(409, [[get_est, get_cur], reservar], "CupoAgotado"), (key, s, c, 409)
    reservar = Call("materias", "POST", f"/api/materias/cursos/{c.id}/reservar-cupo", 200)
    c.inscritos += 1
    if existing:  # reactivar una cancelada
        existing.estado = "activa"
        e = existing
    else:
        e = Enrollment(world.hex24(), s, c)
        world.add_enrollment(e)
    world.idem[key] = (s.id, c.id, 201)
    return answer(201, [[get_est, get_cur], reservar]), (key, s, c, 201)


def _some_enrollment(world: World, student: Student | None = None) -> Enrollment | None:
    pool = world.enrollments.values() if student is None else world.by_student[student.id]
    activas = [e for e in pool if e.estado == "activa"]
    return world.rng.choice(activas) if activas else None


def act_cancelar(world, user, now=0.0):
    """ADMIN cancela cualquiera; un ESTUDIANTE solo las suyas."""
    e = _some_enrollment(world, user.student if user.role == "ESTUDIANTE" else None)
    if e is None:
        return []
    path = f"/api/inscripciones/{e.id}"
    e.estado = "cancelada"
    e.course.inscritos -= 1
    liberar = Call("materias", "POST", f"/api/materias/cursos/{e.course.id}/liberar-cupo", 200)
    return preflight(world, "DELETE", path) + [
        gw("DELETE", path, 200, [Call("inscripciones", "DELETE", path, 200, steps=[liberar])])]


def act_registrar_nota(world, user, now=0.0):
    rng = world.rng
    e = _some_enrollment(world)
    if e is None:
        return []
    path = f"/api/inscripciones/{e.id}/notas"
    body = {"tipo": rng.choice(["parcial1", "parcial2", "final"]), "valor": round(rng.uniform(1.5, 5.0), 1)}
    if rng.random() < 0.05:
        body["valor"] = 7.5
        inner = Call("inscripciones", "POST", path, 422, body=body, error_type="ValidacionFallida")
        return [gw("POST", path, 422, [inner], body=body, error_type="ValidacionFallida")]
    return preflight(world, "POST", path) + [
        gw("POST", path, 201, [Call("inscripciones", "POST", path, 201, body=body)], body=body)]


def act_crear_estudiante(world, user, now=0.0):
    """Cuerpo con datos personales: el colector solo debe dejar programa y estado."""
    rng = world.rng
    nombre, apellido = rng.choice(NOMBRES), rng.choice(APELLIDOS)
    body = {
        "nombre": nombre, "apellido": apellido,
        "correo": f"{nombre.lower()}.{apellido.lower()}{rng.randint(1, 999)}@uptc.edu.co",
        "fecha_nacimiento": f"{rng.randint(1998, 2007)}-0{rng.randint(1, 9)}-1{rng.randint(0, 9)}",
        "programa": rng.choice(world.programas),
        "contacto": {"telefono": f"3{rng.randint(100000000, 199999999)}",
                     "direccion": f"Calle {rng.randint(1, 80)} # {rng.randint(1, 40)}-{rng.randint(1, 99)}",
                     "ciudad": rng.choice(CIUDADES)},
    }
    path = "/api/estudiantes"
    r = rng.random()
    if r < 0.08:
        body.pop("correo")
        status, err = 422, "ValidacionFallida"
    elif r < 0.12:
        status, err = 409, "RegistroDuplicado"
    else:
        status, err = 201, None
        world.students.append(Student(world.hex24(), body["programa"]))
    return preflight(world, "POST", path) + [
        gw("POST", path, status, [Call("estudiantes", "POST", path, status, body=body, error_type=err)],
           body=body, error_type=err)]


def act_crear_documento(world, user, now=0.0):
    rng = world.rng
    s = rng.choice(world.students)
    body = {"tipo": rng.choice(["CC", "TI"]), "numero": str(rng.randint(10**9, 2 * 10**9)), "estudiante": s.id}
    path = "/api/estudiantes/documentos"
    return [gw("POST", path, 201, [Call("estudiantes", "POST", path, 201, body=body)], body=body)]


def act_actualizar_curso(world, user, now=0.0):
    rng = world.rng
    c = rng.choice(world.courses)
    body = {"aula": f"A-{rng.randint(100, 420)}", "horario": rng.choice(["LUN 7-9", "MAR 9-11", "JUE 14-16"]),
            "modalidad": rng.choice(["PRESENCIAL", "VIRTUAL", "HIBRIDA"])}
    path = f"/api/materias/cursos/{c.id}"
    return preflight(world, "PUT", path) + [
        gw("PUT", path, 200, [Call("materias", "PUT", path, 200, body=body)], body=body)]


def act_crear_materia_grande(world, user, now=0.0):
    """JSON de más de 16 KB: los módulos registran "<demasiado-grande>"."""
    path = "/api/materias"
    return [gw("POST", path, 201, [Call("materias", "POST", path, 201, body="<demasiado-grande>")],
               body="<demasiado-grande>")]


def act_modulo_caido(world, user, now=0.0):
    """El gateway no alcanza a Estudiantes: 502 sin línea del módulo."""
    s = world.rng.choice(world.students)
    return [gw("GET", f"/api/estudiantes/{s.id}", 502, error_type="ModuloNoDisponible", wait_ms=1000)]


ACTIONS = {
    "login": act_login,
    "listar_materias": act_listar_materias,
    "listar_cursos": act_listar_cursos,
    "ver_curso": act_ver_curso,
    "detalle_curso": act_detalle_curso,
    "detalle_estudiante": act_detalle_estudiante,
    "mis_inscripciones": act_mis_inscripciones,
    "buscar_estudiantes": act_buscar_estudiantes,
    "subir_foto": act_subir_foto,
    "token_expirado": act_token_expirado,
    "estudiante_escritura_prohibida": act_estudiante_escritura_prohibida,
    "inscribir": act_inscribir,
    "cancelar": act_cancelar,
    "registrar_nota": act_registrar_nota,
    "crear_estudiante": act_crear_estudiante,
    "crear_documento": act_crear_documento,
    "actualizar_curso": act_actualizar_curso,
    "crear_materia_grande": act_crear_materia_grande,
    "modulo_caido": act_modulo_caido,
}


# ---------------------------------------------------------------------------
# Sesiones (generadores): yield (segundos de espera, acción, kwargs) -> reciben el status
# ---------------------------------------------------------------------------
def _think(rng):
    return rng.uniform(2, 35)


def _login(rng):
    status = yield (0, "login", {"fail": rng.random() < 0.06})
    if status != 200:
        yield (rng.uniform(3, 10), "login", {})


BROWSE_EST = [("listar_materias", 3), ("listar_cursos", 4), ("ver_curso", 4), ("detalle_curso", 2),
              ("detalle_estudiante", 2), ("mis_inscripciones", 3),
              ("estudiante_escritura_prohibida", 0.3), ("token_expirado", 0.2), ("modulo_caido", 0.05)]
BROWSE_ADMIN = [("listar_cursos", 3), ("ver_curso", 3), ("listar_materias", 1), ("detalle_curso", 2),
                ("buscar_estudiantes", 1), ("subir_foto", 0.4), ("registrar_nota", 1.5), ("cancelar", 0.5),
                ("crear_estudiante", 0.6), ("crear_documento", 0.3), ("actualizar_curso", 0.3),
                ("crear_materia_grande", 0.03), ("token_expirado", 0.15), ("modulo_caido", 0.05)]


def _weighted(rng, table):
    return rng.choices([a for a, _ in table], weights=[w for _, w in table], k=1)[0]


def _inscribir_con_reintentos(world: World, hot: float, student: Student | None, apertura: bool):
    """Un intento de inscripción y lo que hace el cliente después según la respuesta."""
    rng = world.rng
    wait = rng.uniform(1, 8) if apertura else _think(rng)
    kw = {"hot": hot} if student is None else {"hot": hot, "student": student}
    status, info = yield (wait, "inscribir", kw)
    key, s, c, _ = info
    if status == 409 and c.inscritos >= c.cupo and rng.random() < 0.7:
        # Cupo agotado: intenta otro curso (nueva clave)
        yield (rng.uniform(3, 12), "inscribir", {"hot": hot, "student": s, "avoid": c.id})
    elif status == 503 and rng.random() < 0.8:    # el cliente reintenta con la MISMA clave
        yield (rng.uniform(2, 6), "inscribir", {"key": key, "student": s, "course": c})
    elif status == 201 and rng.random() < 0.06:   # doble clic: misma clave, misma respuesta
        yield (rng.uniform(0.2, 1.5), "inscribir", {"key": key, "student": s, "course": c})
    elif status == 201 and rng.random() < 0.01:   # clave reutilizada para otra inscripción
        yield (rng.uniform(1, 4), "inscribir", {"key": key, "student": s})


def session_estudiante(world: World, user: User, apertura: bool = False):
    """Un ESTUDIANTE consulta y (política nueva del Gateway) se inscribe y cancela
    sus propias inscripciones. En la apertura va directo a los cursos más pedidos."""
    rng = world.rng
    yield from _login(rng)
    yield (_think(rng) / (4 if apertura else 1), "listar_cursos", {})
    hot = 1.3 if apertura else 0.7
    if apertura:
        for _ in range(rng.randint(1, 3)):
            yield from _inscribir_con_reintentos(world, hot, user.student, apertura=True)
    for _ in range(rng.randint(2, 8)):
        action = _weighted(rng, BROWSE_EST)
        yield (_think(rng), action, {})
        if action == "token_expirado":
            yield from _login(rng)
    if not apertura and rng.random() < 0.3:
        for _ in range(rng.choice([1, 1, 2])):
            yield from _inscribir_con_reintentos(world, hot, user.student, apertura=False)
    if rng.random() < 0.08:
        yield (_think(rng), "cancelar", {})


def session_admin(world: World, user: User, apertura: bool = False):
    """Un ADMIN (secretaría) consulta cursos, inscribe a estudiantes cualesquiera y
    hace el resto de escrituras (notas, estudiantes, cursos...)."""
    rng = world.rng
    yield from _login(rng)
    yield (_think(rng) / (4 if apertura else 1), "listar_cursos", {})
    n_insc = rng.randint(2, 5) if apertura else rng.choice([0, 1, 1, 2, 3])
    hot = 1.3 if apertura else 0.7
    for _ in range(n_insc):
        if not apertura and rng.random() < 0.5:
            yield (_think(rng), _weighted(rng, BROWSE_ADMIN), {})
        yield from _inscribir_con_reintentos(world, hot, None, apertura)
    for _ in range(rng.randint(0, 4)):
        action = _weighted(rng, BROWSE_ADMIN)
        yield (_think(rng), action, {})
        if action == "token_expirado":
            yield from _login(rng)


# ---------------------------------------------------------------------------
# Motor
# ---------------------------------------------------------------------------
def execute(world: World, user: User, action: str, kwargs: dict, now: float, out: list):
    """Ejecuta la acción en 'now', agrega las líneas a out y devuelve lo que ve el
    cliente (status final; para inscribir, (status, info))."""
    result = ACTIONS[action](world, user, now=now, **kwargs)
    info = None
    if isinstance(result, tuple):
        result, info = result
    t = now
    status = None
    for call in result:
        lines, end = render(world, call, t, world.trace_id(), user)
        out.extend(lines)
        status = call.status
        t = end + world.rng.uniform(0.005, 0.03)
    return (status, info) if info is not None else status


def plan_sessions(world: World, start: date, days: int):
    """(inicio, user, generador) de todas las sesiones del periodo."""
    rng = world.rng
    plans = []
    for d in range(days):
        day0 = datetime(start.year, start.month, start.day, tzinfo=timezone.utc) + timedelta(days=d)
        for user in world.users:
            # Apertura de inscripciones: primer día, 13:00-13:12 UTC (8:00 en Colombia).
            # Entran sobre todo estudiantes (se inscriben solos) y algunas secretarías.
            if d == 0 and rng.random() < (0.5 if user.role == "ESTUDIANTE" else 0.4):
                t = day0.timestamp() + 13 * 3600 + rng.uniform(0, 720)
                session = session_admin if user.role == "ADMIN" else session_estudiante
                plans.append((t, user, session(world, user, apertura=True)))
            lam = 1.6 if user.role == "ADMIN" else 0.9
            for _ in range(_poisson(rng, lam)):
                hour = rng.choices(range(24), weights=HOUR_WEIGHTS, k=1)[0]
                t = day0.timestamp() + hour * 3600 + rng.uniform(0, 3600)
                gen = session_admin(world, user) if user.role == "ADMIN" else session_estudiante(world, user)
                plans.append((t, user, gen))
    return plans


def _poisson(rng, lam):
    k, p, limit = 0, 1.0, math.exp(-lam)
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def simulate(world: World, start: date, days: int) -> list[dict]:
    """Corre todas las sesiones en orden temporal global y devuelve las líneas."""
    heap, seq = [], 0
    for t, user, gen in plan_sessions(world, start, days):
        step = next(gen, None)
        if step is not None:
            heapq.heappush(heap, (t + step[0], seq, user, gen, step))
            seq += 1
    lines: list[dict] = []
    end_limit = datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp() + days * 86400
    while heap:
        t, _, user, gen, (_, action, kwargs) = heapq.heappop(heap)
        if t >= end_limit - 60:
            continue  # no se pasa del último día pedido
        result = execute(world, user, action, kwargs, t, lines)
        try:
            step = gen.send(result)
        except StopIteration:
            continue
        heapq.heappush(heap, (t + 0.05 + step[0], seq, user, gen, step))
        seq += 1
    return lines


# ---------------------------------------------------------------------------
# Escritura RAW por hora
# ---------------------------------------------------------------------------
def noise_line(rng, service: str, line: dict) -> str:
    if service in JAVA:
        thread = f"http-nio-{3000 if service == 'gateway' else 3002}-exec-{rng.randint(1, 10)}"
        msg = rng.choice(["c.e.g.cache.CacheRespuestas - Cache HIT materias",
                          "o.s.web.servlet.DispatcherServlet - Completed initialization in 2 ms",
                          "c.u.m.service.CursoService - Reserva de cupo procesada"])
        return f"{line['ts'][:10]} {line['ts'][11:19]}  INFO [{thread}] {msg}"
    if service == "inscripciones" and rng.random() < 0.5:
        return json.dumps({"evento": "ReservaIncierta", "fecha": line["ts"], "trace_id": line["trace_id"],
                           "causa": "timeout"})
    return f"{line['method']} {line['path']} {line['status']} {rng.uniform(1, 90):.3f} ms - {rng.randint(40, 900)}"


INVALID_LINES = [
    # JSON cortado (el proceso murió a mitad de la escritura)
    'DLK {"ts":"{ts}","service":"gateway","instance":"ip-10-0-1-11","trace_id":"dead00beef00cafe","meth',
    # status como texto y sin trace_id
    '{"ts":"{ts}","service":"materias","instance":"ip-10-0-1-41","method":"GET",'
    '"path":"/api/materias","query":null,"status":"200","latency_ms":5,"user_id":null,"role":null,'
    '"idempotency_key":null,"error_type":null,"request_body":null}',
]


class RawWriter:
    """Agrupa líneas por <service>-<instance>-AAAAMMDD-HH y las escribe."""

    def __init__(self, raw_dir: Path, rng: random.Random, prefix_ratio=0.5, noise_ratio=0.02):
        self.raw_dir = Path(raw_dir)
        self.rng = rng
        self.prefix_ratio = prefix_ratio
        self.noise_ratio = noise_ratio
        self.files: dict[str, list[dict]] = defaultdict(list)

    @staticmethod
    def file_name(line: dict) -> str:
        ts = line["ts"]
        return f"{line['service']}-{line['instance']}-{ts[0:4]}{ts[5:7]}{ts[8:10]}-{ts[11:13]}.jsonl"

    def add(self, lines):
        for line in lines:
            self.files[self.file_name(line)].append(line)

    def write(self, invalid=INVALID_LINES) -> dict:
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        rng = self.rng
        names = sorted(self.files)
        invalid_at = {names[i * len(names) // max(len(invalid), 1)]: inv
                      for i, inv in enumerate(invalid)} if names else {}
        stats = {"archivos": 0, "lineas_dlk": 0, "con_prefijo": 0, "ruido": 0, "invalidas": 0}
        now = time.time()
        for name in names:
            # El middleware escribe al terminar la respuesta: orden por fin, no por llegada
            lines = sorted(self.files[name], key=lambda l: (_end(l), l["trace_id"]))
            out = []
            for line in lines:
                text = json.dumps(line, ensure_ascii=False, separators=(",", ":"))
                if rng.random() < self.prefix_ratio:
                    text = "DLK " + text
                    stats["con_prefijo"] += 1
                out.append(text)
                if rng.random() < self.noise_ratio:
                    out.append(noise_line(rng, line["service"], line))
                    stats["ruido"] += 1
            if name in invalid_at:
                out.insert(len(out) // 2, invalid_at[name].replace("{ts}", lines[0]["ts"]))
                stats["invalidas"] += 1
            path = self.raw_dir / name
            with open(path, "a", encoding="utf-8", newline="\n") as fh:
                fh.write("\n".join(out) + "\n")
            # mtime = fin de la hora (el archivo dejó de crecer entonces), nunca en el futuro
            hour_end = datetime.strptime(name.rsplit("-", 2)[-2] + name.rsplit("-", 1)[-1][:2],
                                         "%Y%m%d%H").replace(tzinfo=timezone.utc).timestamp() + 3600
            mtime = min(hour_end, now - 600)
            os.utime(path, (mtime, mtime))
            stats["archivos"] += 1
            stats["lineas_dlk"] += len(lines)
        return stats


def _end(line: dict) -> float:
    dt = datetime.fromisoformat(line["ts"].replace("Z", "+00:00"))
    return dt.timestamp() + line["latency_ms"] / 1000


def generate(root, start: date, days: int, seed: int, users: int = 300) -> dict:
    rng = random.Random(seed)
    world = build_world(rng, n_users=users)
    lines = simulate(world, start, days)
    writer = RawWriter(Path(root) / "raw", rng)
    writer.add(lines)
    stats = writer.write()
    stats["trazas"] = len({l["trace_id"] for l in lines})
    stats["por_servicio"] = dict(sorted(_count(lines, "service").items()))
    return stats


def _count(lines, key):
    out = defaultdict(int)
    for l in lines:
        out[l[key]] += 1
    return out


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    p = argparse.ArgumentParser(
        description="Genera RAW de ejemplo en <root>/raw con el formato de los middlewares DLK "
                    "(trazas gateway -> módulos con el mismo trace_id). Reproducible con --seed.",
        epilog="Ejemplo: python generate_requests.py --root datalake --start 2026-11-16 --days 3 --seed 7",
    )
    p.add_argument("--root", required=True, help="carpeta raíz del datalake (se escribe en raw/)")
    p.add_argument("--start", required=True, type=date.fromisoformat, help="primer día AAAA-MM-DD (UTC)")
    p.add_argument("--days", required=True, type=int, help="número de días a generar")
    p.add_argument("--seed", required=True, type=int, help="semilla (misma semilla = mismos archivos)")
    p.add_argument("--users", type=int, default=300, help="usuarios simulados (por defecto 300)")
    args = p.parse_args(argv)
    stats = generate(args.root, args.start, args.days, args.seed, args.users)
    print(f"RAW generado en {Path(args.root) / 'raw'}")
    print(f"  archivos: {stats['archivos']}  líneas DLK: {stats['lineas_dlk']} "
          f"(con prefijo: {stats['con_prefijo']})  trazas: {stats['trazas']}")
    print(f"  ruido: {stats['ruido']}  inválidas: {stats['invalidas']}")
    print("  por servicio: " + ", ".join(f"{k}={v}" for k, v in stats["por_servicio"].items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
