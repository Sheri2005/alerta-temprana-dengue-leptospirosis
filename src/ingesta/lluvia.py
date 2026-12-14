"""Lluvia diaria CHIRPS v2.0 (0,05°) desde NOAA ERDDAP -> suma por semana epidemiológica.

Para cada provincia se promedia una ventana de 5 x 5 celdas (unos 25 x 25 km) centrada en la capital.
Si ERDDAP no responde, la semana queda con la lluvia ERA5 de Open-Meteo y se marca la fuente.
"""
from __future__ import annotations

import io
import sys
import time
from datetime import date, timedelta

import pandas as pd
import requests

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1]))
from comun import INICIO, RAW, provincias, semana_epi  # noqa: E402

ERDDAP = "https://coastwatch.pfeg.noaa.gov/erddap/griddap/chirps20GlobalDailyP05.csv"
MEDIA_VENTANA = 0.10  # grados a cada lado (5 celdas de 0,05°)


def pedir(lat: float, lon: float, desde: date, hasta: date) -> pd.DataFrame:
    a, b = round(lat - MEDIA_VENTANA, 3), round(lat + MEDIA_VENTANA, 3)
    for lat_rango in ((a, b), (b, a)):  # el orden de la latitud depende del dataset
        consulta = (f"precip[({desde}T00:00:00Z):1:({hasta}T00:00:00Z)]"
                    f"[({lat_rango[0]}):1:({lat_rango[1]})]"
                    f"[({round(lon - MEDIA_VENTANA, 3)}):1:({round(lon + MEDIA_VENTANA, 3)})]")
        r = requests.get(f"{ERDDAP}?{consulta}", timeout=300)
        if r.status_code == 200:
            d = pd.read_csv(io.StringIO(r.text), skiprows=[1])  # la fila 2 trae las unidades
            d["fecha"] = pd.to_datetime(d.time).dt.date
            return d.groupby("fecha", as_index=False).precip.mean()
    r.raise_for_status()


def descargar(fin: date) -> pd.DataFrame:
    filas = []
    for p in provincias().itertuples():
        for anio in range(INICIO.year, fin.year + 1):
            desde = max(INICIO, date(anio, 1, 1))
            hasta = min(fin, date(anio, 12, 31))
            for intento in range(4):
                try:
                    d = pedir(p.lat, p.lon, desde, hasta)
                    d["provincia"] = p.provincia
                    filas.append(d)
                    break
                except Exception as e:
                    print(f"  CHIRPS {p.provincia} {anio}: reintento {intento + 1} ({e})", flush=True)
                    time.sleep(15 * (intento + 1))
            else:
                print(f"  CHIRPS {p.provincia} {anio}: sin datos (se usará ERA5)", flush=True)
        print(f"  lluvia {p.provincia} lista", flush=True)
    return pd.concat(filas) if filas else pd.DataFrame(columns=["fecha", "precip", "provincia"])


def semanal(d: pd.DataFrame) -> pd.DataFrame:
    se = pd.to_datetime(d.fecha).map(semana_epi)
    d = d.assign(anio=[s[0] for s in se], semana=[s[1] for s in se])
    g = d.groupby(["provincia", "anio", "semana"]).agg(lluvia=("precip", "sum"), dias=("precip", "count")).reset_index()
    return g[g.dias == 7].drop(columns="dias")


if __name__ == "__main__":
    fin = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today() - timedelta(days=7)
    RAW.mkdir(parents=True, exist_ok=True)
    d = descargar(fin)
    d.to_csv(RAW / "lluvia_diaria_chirps.csv", index=False)
    semanal(d).round(2).to_csv(RAW / "lluvia_semanal.csv", index=False)
    print("lluvia_semanal.csv listo")
