"""Límites provinciales (geoBoundaries ECU ADM1, licencia abierta) -> data/provincias.geojson.

Cada polígono lleva properties.provincia con el mismo nombre que usa el resto del proyecto.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comun import DATOS, NOMBRE, clave_provincia  # noqa: E402

API = "https://www.geoboundaries.org/api/current/gbOpen/ECU/ADM1/"
RESPALDO = ("https://github.com/wmgeolab/geoBoundaries/raw/main/releaseData/gbOpen/ECU/ADM1/"
            "geoBoundaries-ECU-ADM1_simplified.geojson")


def descargar() -> dict:
    try:
        meta = requests.get(API, timeout=60).json()
        return requests.get(meta["simplifiedGeometryGeoJSON"], timeout=120).json()
    except Exception as e:
        print(f"  API de geoBoundaries no disponible ({e}); uso el respaldo de GitHub", flush=True)
        return requests.get(RESPALDO, timeout=120).json()


if __name__ == "__main__":
    geo = descargar()
    feats = []
    for f in geo["features"]:
        clave = clave_provincia(f["properties"].get("shapeName", ""))
        if clave:  # descarta zonas no delimitadas
            f["properties"] = {"provincia": NOMBRE[clave]}
            feats.append(f)
    faltan = set(NOMBRE.values()) - {f["properties"]["provincia"] for f in feats}
    print(f"provincias.geojson: {len(feats)} polígonos; sin polígono: {sorted(faltan) or 'ninguna'}")
    (DATOS / "provincias.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": feats}), encoding="utf-8")
