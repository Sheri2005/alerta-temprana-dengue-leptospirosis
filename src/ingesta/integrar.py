"""Une todas las fuentes en data/historico.csv: una fila por provincia x enfermedad x semana epidemiológica.

Columnas: provincia, enfermedad, fecha (domingo de inicio de la SE), anio, semana, casos, lluvia, agua,
temperatura, humedad, densidad, origen, lluvia_fuente.
- casos: incidencia semanal extraída de las gacetas del MSP (vacío si esa semana no se pudo extraer; no se imputa 0).
- lluvia: CHIRPS; si falta, ERA5 (columna lluvia_fuente).
- agua: % del área provincial con agua superficial temporal (Sentinel-1, exportado desde Earth Engine).
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comun import DATOS, NOMBRE, RAW, clave_provincia, inicio_se, provincias  # noqa: E402


def leer(nombre: str) -> pd.DataFrame | None:
    ruta = RAW / nombre
    return pd.read_csv(ruta) if ruta.exists() else None


def main():
    prov = provincias()
    clima = leer("clima_semanal.csv")
    if clima is None:
        raise SystemExit("Falta data/raw/clima_semanal.csv (ejecutar src/ingesta/clima.py)")
    base = clima.merge(prov[["provincia", "densidad"]], on="provincia")

    lluvia = leer("lluvia_semanal.csv")
    if lluvia is not None and len(lluvia):
        base = base.merge(lluvia, on=["provincia", "anio", "semana"], how="left")
    else:
        base["lluvia"] = float("nan")
    base["lluvia_fuente"] = base.lluvia.notna().map({True: "CHIRPS", False: "ERA5"})
    base["lluvia"] = base.lluvia.fillna(base.lluvia_era5)

    agua = leer("agua_sentinel1.csv")
    archivos_gee = sorted((RAW / "gee").glob("*.csv")) if (RAW / "gee").exists() else []
    if archivos_gee:  # los CSV que exporta Earth Engine, uno por año
        agua = pd.concat([pd.read_csv(a) for a in archivos_gee], ignore_index=True)
        agua.to_csv(RAW / "agua_sentinel1.csv", index=False)
        print(f"agua: {len(archivos_gee)} archivos de Earth Engine unidos ({len(agua)} filas)")
    if agua is not None and len(agua):
        agua["provincia"] = agua.provincia.map(lambda x: NOMBRE.get(clave_provincia(x)))
        agua = agua.dropna(subset=["provincia"])
        agua["fecha"] = pd.to_datetime(agua.fecha)
        from comun import semana_epi
        se = agua.fecha.map(semana_epi)
        agua = agua.assign(anio=[s[0] for s in se], semana=[s[1] for s in se])
        columnas = {"agua": "mean", **({"lluvia": "mean"} if "lluvia" in agua else {})}
        agua = agua.groupby(["provincia", "anio", "semana"], as_index=False).agg(columnas)
        if "lluvia" in agua:  # CHIRPS promediado en la provincia (Earth Engine): fuente preferida
            agua = agua.rename(columns={"lluvia": "lluvia_gee"})
        base = base.merge(agua, on=["provincia", "anio", "semana"], how="left")
        if "lluvia_gee" in base:
            usar = base.lluvia_gee.notna()
            base.loc[usar, "lluvia"] = base.loc[usar, "lluvia_gee"]
            base.loc[usar, "lluvia_fuente"] = "CHIRPS"
            base = base.drop(columns="lluvia_gee")
        # Sentinel-1 pasa cada 6 a 12 días: una semana sin imagen toma la última observación (máx. 2 semanas).
        base = base.sort_values(["provincia", "anio", "semana"])
        base["agua"] = base.groupby("provincia").agua.transform(lambda s: s.ffill(limit=2))
    else:
        print("AVISO: falta data/raw/agua_sentinel1.csv (exportarlo desde gee/agua_sentinel1.js); 'agua' queda vacía")
        base["agua"] = float("nan")

    casos = leer("casos_msp_semanal.csv")
    if casos is None:
        raise SystemExit("Falta data/raw/casos_msp_semanal.csv (ejecutar src/ingesta/extraer_msp.py)")
    filas = []
    for enf in ["dengue", "leptospirosis"]:
        b = base.copy()
        b["enfermedad"] = enf
        c = casos[casos.enfermedad == enf][["provincia", "anio", "semana", "casos"]]
        filas.append(b.merge(c, on=["provincia", "anio", "semana"], how="left"))
    h = pd.concat(filas)
    h["fecha"] = [inicio_se(a, s) for a, s in zip(h.anio, h.semana)]
    h["origen"] = "REAL"
    cols = ["provincia", "enfermedad", "fecha", "anio", "semana", "casos", "lluvia", "agua",
            "temperatura", "humedad", "densidad", "origen", "lluvia_fuente"]
    h = h[cols].sort_values(["enfermedad", "provincia", "fecha"]).round(3)
    h.to_csv(DATOS / "historico.csv", index=False)
    resumen = h.groupby("enfermedad").agg(filas=("casos", "size"), con_casos=("casos", "count"),
                                          con_agua=("agua", "count"), desde=("fecha", "min"), hasta=("fecha", "max"))
    print(resumen.to_string())
    print("historico.csv listo")


if __name__ == "__main__":
    main()
