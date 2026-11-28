import json

import pytest

import lakelib as L

POLICY = L.Policy.load()
FORBIDDEN = ["nombre", "apellido", "correo", "telefono", "direccion", "ciudad", "fechaNacimiento",
             "fecha_nacimiento", "documento", "numero", "password", "clave", "token", "authorization",
             "Authorization", "PASSWORD", "accessToken", "correoInstitucional", "nuevaClave"]


def all_keys(value):
    if isinstance(value, dict):
        for k, v in value.items():
            yield k
            yield from all_keys(v)
    elif isinstance(value, list):
        for v in value:
            yield from all_keys(v)


def poisoned(depth=3):
    """Objeto con todas las llaves prohibidas en cada nivel."""
    node = {k: "secreto" for k in FORBIDDEN}
    for _ in range(depth):
        node = {**{k: "secreto" for k in FORBIDDEN}, "hijo": node, "lista": [node]}
    return node


def test_only_allowed_fields_survive():
    body = {"estudianteId": "65a1b2c3d4e5f60718293a4b", "cursoId": "5", "periodo": "2027-1",
            "nombre": "Ana", "comentario": "hola"}
    kind, text = POLICY.clean_body("POST", "/api/inscripciones", body)
    assert kind == "json"
    assert json.loads(text) == {"estudianteId": "65a1b2c3d4e5f60718293a4b", "cursoId": "5",
                                "periodo": "2027-1"}


def test_endpoint_not_in_policy_keeps_empty_body():
    kind, text = POLICY.clean_body("POST", "/api/no/existe", {"cursoId": 1, "x": 2})
    assert (kind, text) == ("json", "{}")


@pytest.mark.parametrize("key", list(POLICY.permitidos))
def test_forbidden_keys_never_pass_on_any_endpoint_even_nested(key):
    method, route = key.split(" ", 1)
    body = poisoned()
    # Las llaves permitidas también traen basura anidada
    for field in POLICY.permitidos[key]:
        body[field] = poisoned(2)
    _kind, text = POLICY.clean_body(method, route, body)
    keys = {k.lower() for k in all_keys(json.loads(text))}
    for bad in FORBIDDEN:
        assert bad.lower() not in keys
    assert "secreto" not in text


def test_forbidden_key_inside_allowed_object_is_removed():
    policy = L.Policy({"permitidos": {"POST /x": ["meta"]}, "prohibidos": ["password"],
                       "prohibidos_si_contiene": ["token"]})
    body = {"meta": {"ok": 1, "password": "p", "deep": [{"refresh_token": "t", "v": 2}]}}
    _kind, text = policy.clean_body("POST", "/x", body)
    assert json.loads(text) == {"meta": {"ok": 1, "deep": [{"v": 2}]}}


def test_forbidden_wins_over_permitted():
    policy = L.Policy({"permitidos": {"POST /x": ["clave", "cupo"]}, "prohibidos": ["clave"]})
    assert json.loads(policy.clean_body("POST", "/x", {"clave": "1", "cupo": 3})[1]) == {"cupo": 3}


def test_email_in_allowed_value_is_redacted():
    _k, text = POLICY.clean_body("POST", "/api/materias/docentes", {"especialidad": "ana@uptc.edu.co"})
    assert "@" not in text


@pytest.mark.parametrize("raw,kind", [
    (None, "vacio"), ("<no-json>", "binario"), ("<omitido>", "omitido"),
    ("<demasiado-grande>", "demasiado_grande"),
])
def test_body_kinds(raw, kind):
    assert POLICY.clean_body("POST", "/api/inscripciones", raw) == (kind, None)


def test_query_personal_filters_are_redacted():
    q = POLICY.clean_query("ciudad=Tunja&nombre=Ana&page=0&correo=a%40b.co")
    assert "Tunja" not in q and "Ana" not in q and "@" not in q and "%40" not in q
    assert "page=0" in q
    assert POLICY.clean_query(None) is None
