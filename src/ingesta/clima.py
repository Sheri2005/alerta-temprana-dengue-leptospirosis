"""Temperatura y humedad diarias (Open-Meteo, reanálisis ERA5) -> promedio por semana epidemiológica.

Un punto por provincia: la capital provincial (donde se concentra la población y la notificación).
"""
from __future__ import annotations

import sys
import time
from datetime import date, timedelta

import pandas as pd
import requests

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1]))
from comun import INICIO, RAW, provincias, semana_epi  # noqa: E402

URL = "https://archive-api.open-meteo.com/v1/archive"


def descargar(fin: date) -> pd.DataFrame:
    filas = []
    for p in provincias().itertuples():
        for intento in range(5):
            try:
                r = requests.get(URL, params=dict(
                    latitude=p.lat, longitude=p.lon, start_date=INICIO.isoformat(), end_date=fin.isoformat(),
                    daily="temperature_2m_mean,relative_humidity_2m_mean,precipitation_sum",
                    timezone="America/Guayaquil"), timeout=120)
                r.raise_for_status()
                break
            except Exception as e:  # límite de uso o corte de red: reintentar
                print(f"  {p.provincia}: reintento {intento + 1} ({e})", flush=True)
                time.sleep(10 * (intento + 1))
        else:
            raise SystemExit(f"Open-Meteo no respondió para {p.provincia}")
        d = pd.DataFrame(r.json()["daily"])
        d["provincia"] = p.provincia
        filas.append(d)
        print(f"  clima {p.provincia}: {len(d)} días", flush=True)
        time.sleep(1)
    d = pd.concat(filas)
    d["fecha"] = pd.to_datetime(d.time)
    return d


def semanal(d: pd.DataFrame) -> pd.DataFrame:
    se = d.fecha.map(semana_epi)
    d["anio"] = [s[0] for s in se]
    d["semana"] = [s[1] for s in se]
    g = d.groupby(["provincia", "anio", "semana"]).agg(
        temperatura=("temperature_2m_mean", "mean"),
        humedad=("relative_humidity_2m_mean", "mean"),
        lluvia_era5=("precipitation_sum", "sum"),
        dias=("time", "count"),
    ).reset_index()
    return g[g.dias == 7].drop(columns="dias")  # solo semanas completas


if __name__ == "__main__":
    fin = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today() - timedelta(days=7)
    RAW.mkdir(parents=True, exist_ok=True)
    d = descargar(fin)
    d.to_csv(RAW / "clima_diario_openmeteo.csv", index=False)
    semanal(d).round(2).to_csv(RAW / "clima_semanal.csv", index=False)
    print("clima_semanal.csv listo")
