"""export_agregados.py + build_dashboard.py sobre un lago pequeño."""
import json
import re

import build_dashboard
import export_agregados


def test_export_and_build_self_contained_dashboard(generated_lake, tmp_path):
    root, _ = generated_lake
    out = tmp_path / "agregados"
    meta = export_agregados.export(root, out)
    # Un CSV por vista y los agregados de los hallazgos, todos declarados en metadata.json
    for name in ("trafico_diario", "picos_resumen", "picos_serie_minuto", "mezcla_diaria", "calidad_resumen",
                 "embudo", "matriz_semana_hora", "capacidad_hora", "cache_diario", "lago_particiones",
                 "epoca_inscripciones"):
        assert (out / f"{name}.csv").exists()
        assert f"{name}.csv" in meta["archivos"]
    saved = json.loads((out / "metadata.json").read_text(encoding="utf-8"))
    for key in ("fuente", "rango", "filas_totales", "generado_en_utc", "simulador", "supuestos_hallazgos"):
        assert key in saved
    assert saved["datos_simulados"] is True
    assert saved["filas_totales"] > 0

    html_path = tmp_path / "index.html"
    info = build_dashboard.build(out, html_path)
    html = html_path.read_text(encoding="utf-8")
    assert info["bytes"] > 10_000
    assert "DATOS SIMULADOS" in html and "SUPUESTOS.md" in html
    # Autocontenido: ningún script, hoja de estilo ni imagen externa
    assert not re.search(r'<(script|link|img)[^>]+(src|href)="https?://', html)
    assert "__DATOS__" not in html
    # Los datos incrustados son JSON válido y traen todas las tablas
    payload = re.search(r'<script type="application/json" id="datos">(.*?)</script>', html, re.S).group(1)
    data = json.loads(payload)
    assert set(data["tablas"]) == {p.stem for p in out.glob("*.csv")}
    assert data["metadata"]["filas_totales"] == saved["filas_totales"]
