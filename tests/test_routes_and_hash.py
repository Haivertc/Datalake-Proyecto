import hashlib
import re

import pytest

import lakelib as L


@pytest.mark.parametrize("path,route", [
    ("/api/inscripciones/65a1b2c3d4e5f60718293a4b/notas", "/api/inscripciones/:id/notas"),
    ("/api/materias/cursos/12/reservar-cupo", "/api/materias/cursos/:id/reservar-cupo"),
    ("/api/estudiantes/0f8fad5b-d9cb-469f-a165-70867728950e", "/api/estudiantes/:id"),
    ("/api/estudiantes/65A1B2C3D4E5F60718293A4B/detalle", "/api/estudiantes/:id/detalle"),
    ("/api/inscripciones/notas/65a1b2c3d4e5f60718293a4b", "/api/inscripciones/notas/:id"),
    ("/api/materias/", "/api/materias"),
    ("/API//Materias/cursos", "/api/materias/cursos"),
    ("/api/inscripciones?cursoId=5", "/api/inscripciones"),
    ("/", "/"),
])
def test_normalize_route(path, route):
    assert L.normalize_route(path) == route


@pytest.mark.parametrize("segment", ["abc", "65a1b2c3d4e5f60718293a4", "v1", "12a", "reservar-cupo"])
def test_segments_that_are_not_ids_stay(segment):
    assert L.normalize_route(f"/api/{segment}") == f"/api/{segment.lower()}"


def test_user_hash_is_sha256_of_salt_plus_id_cut_to_16_hex():
    h = L.user_hash("42", "sal")
    assert h == hashlib.sha256(b"sal42").hexdigest()[:16]
    assert re.fullmatch(r"[0-9a-f]{16}", h)
    assert L.user_hash("42", "sal") == h              # determinista
    assert L.user_hash("42", "otra-sal") != h          # depende de la sal
    assert L.user_hash("43", "sal") != h
    assert L.user_hash(None, "sal") is None


def test_salt_from_env_and_dev_fallback(monkeypatch, capsys):
    monkeypatch.setenv("DLK_HASH_SALT", "x")
    assert L.get_salt() == "x"
    monkeypatch.delenv("DLK_HASH_SALT")
    monkeypatch.setattr(L, "_warned", False)
    assert L.get_salt() == L.DEV_SALT
    assert "DLK_HASH_SALT" in capsys.readouterr().err
