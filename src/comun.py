"""Utilidades compartidas: provincias, normalización de nombres y semana epidemiológica."""
from __future__ import annotations

import re
import unicodedata
from datetime import date
from pathlib import Path

import pandas as pd
from epiweeks import Week

RAIZ = Path(__file__).resolve().parents[1]
DATOS = RAIZ / "data"
RAW = DATOS / "raw"
CONFIG = RAIZ / "config"

INICIO = date(2020, 1, 1)


def provincias() -> pd.DataFrame:
    """24 provincias con capital (punto representativo), población Censo 2022 (INEC) y superficie."""
    p = pd.read_csv(CONFIG / "provincias.csv")
    p["densidad"] = (p.poblacion_2022 / p.superficie_km2).round(2)
    p["clave"] = p.provincia.map(normalizar)
    return p


def normalizar(texto: str) -> str:
    """'Santo Domingo de los Tsáchilas' -> 'SANTO DOMINGO DE LOS TSACHILAS'."""
    t = str(texto).replace("Ã‘", "N").replace("Ã±", "n")  # texto con codificación rota en algunas gacetas
    t = unicodedata.normalize("NFD", t)
    t = "".join(c for c in t if unicodedata.category(c) != "Mn")
    t = re.sub(r"[^A-Za-z ]", " ", t).upper()
    return re.sub(r"\s+", " ", t).strip()


# Variantes con que aparecen las provincias en las gacetas del MSP y en geoBoundaries.
ALIAS = {
    "SANTO DOMINGO": "SANTO DOMINGO DE LOS TSACHILAS",
    "STO DOMINGO DE LOS TSACHILAS": "SANTO DOMINGO DE LOS TSACHILAS",
    "SANTO DOMINGO DE LOS TSACHILA": "SANTO DOMINGO DE LOS TSACHILAS",
    "ZAMORA": "ZAMORA CHINCHIPE",
    "MORONA": "MORONA SANTIAGO",
    "CANAR": "CANAR",
    "GALAPAGOS": "GALAPAGOS",
    "PROVINCIA DE GALAPAGOS": "GALAPAGOS",
}


def clave_provincia(texto: str) -> str | None:
    """Clave normalizada de una de las 24 provincias, o None. Acepta nombres truncados ('ZAMORA CHI..')."""
    truncado = str(texto).rstrip().endswith(("..", "…"))
    n = normalizar(texto)
    n = re.sub(r"^PROVINCIA (DE |DEL )?", "", n)
    n = ALIAS.get(n, n)
    if n in CLAVES:
        return n
    sin_espacios = n.replace(" ", "")
    for c in CLAVES:  # letras sueltas en PDFs con renglones superpuestos: "L O S R I OS"
        if c.replace(" ", "") == sin_espacios:
            return c
    if truncado and len(n) >= 4:
        candidatas = [c for c in CLAVES if c.startswith(n)]
        if len(candidatas) == 1:
            return candidatas[0]
    return None


CLAVES = set(provincias().clave)
NOMBRE = dict(zip(provincias().clave, provincias().provincia))


def semana_epi(d) -> tuple[int, int, date]:
    """(año epidemiológico, SE, domingo de inicio) según el calendario MMWR que usa el MSP."""
    w = Week.fromdate(pd.Timestamp(d).date())
    return w.year, w.week, w.startdate()


def inicio_se(anio: int, se: int) -> date:
    return Week(int(anio), int(se)).startdate()
