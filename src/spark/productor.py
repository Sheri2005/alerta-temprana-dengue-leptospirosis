"""Productor Kafka: reproduce el histórico real como si llegara en tiempo real.

Envía, semana a semana y en orden cronológico, los casos (tópico casos-reportados) y las variables
ambientales (tópico clima) de las 24 provincias. Empieza 6 semanas antes de 2025 para que el
streaming tenga los rezagos de 1 a 4 semanas y luego reproduce todo 2025-2026 (periodo de prueba).
"""
from __future__ import annotations

import json
import os
import sys
import time

import pandas as pd
from kafka import KafkaProducer

SERVIDOR = os.environ.get("KAFKA", "kafka:9092")
PAUSA = float(os.environ.get("PAUSA_SEMANA", "3"))  # segundos entre semanas simuladas

h = pd.read_csv("/app/data/historico.csv", parse_dates=["fecha"])
inicio = pd.Timestamp("2025-01-01") - pd.Timedelta(weeks=6)
h = h[h.fecha >= inicio].sort_values("fecha")
p = KafkaProducer(bootstrap_servers=SERVIDOR, key_serializer=str.encode,
                  value_serializer=lambda x: json.dumps(x, ensure_ascii=False, default=str).encode())
semanas = h.fecha.drop_duplicates().tolist()
print(f"Reproduciendo {len(semanas)} semanas ({semanas[0].date()} a {semanas[-1].date()})", flush=True)
for n, (fecha, g) in enumerate(h.groupby("fecha"), 1):
    for r in g.to_dict("records"):
        clave = {"provincia": r["provincia"], "enfermedad": r["enfermedad"], "fecha": str(fecha.date()),
                 "anio": int(r["anio"]), "semana": int(r["semana"]), "origen": r["origen"]}
        k = f'{r["provincia"]}|{r["enfermedad"]}'
        casos = None if pd.isna(r["casos"]) else float(r["casos"])
        p.send("casos-reportados", key=k, value={**clave, "casos": casos})
        p.send("clima", key=k, value={**clave, **{c: (None if pd.isna(r[c]) else float(r[c]))
                                                  for c in ["lluvia", "agua", "temperatura", "humedad", "densidad"]}})
    p.flush()
    print(f"  semana {n}/{len(semanas)}: {fecha.date()} enviada", flush=True)
    time.sleep(PAUSA)
print("Reproducción terminada", flush=True)
sys.exit(0)
