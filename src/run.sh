#!/usr/bin/env bash
# Orquesta el flujo completo dentro del contenedor spark.
set -euo pipefail
cd /app
log() { echo -e "\n========== $* ==========" ; }

log "1. Ingesta de datos reales (se omite lo que ya está descargado)"
mkdir -p data/raw
[ -s data/raw/clima_semanal.csv ] || python3 src/ingesta/clima.py
# La lluvia CHIRPS llega desde Earth Engine (data/raw/gee). lluvia.py (ERDDAP de la NOAA) es una vía alternativa manual.
[ -s data/provincias.geojson ] || python3 src/ingesta/geo.py || echo "AVISO: sin GeoJSON (el mapa no se mostrará)"
[ -s data/raw/msp/manifiesto.csv ] || python3 src/ingesta/gacetas_msp.py
[ -s data/raw/casos_msp_semanal.csv ] || python3 src/ingesta/extraer_msp.py
python3 src/ingesta/integrar.py

log "2. Esperando HDFS"
until python3 -c "import urllib.request;urllib.request.urlopen('http://namenode:9870/',timeout=5)" 2>/dev/null; do sleep 5; done
# Tras un reinicio, HDFS pasa unos segundos en «safe mode» (solo lectura): se espera a que salga.
until python3 -c "
import json, urllib.request
q = 'http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo'
d = json.load(urllib.request.urlopen(q, timeout=5))['beans'][0]
raise SystemExit(1 if d.get('Safemode') else 0)" 2>/dev/null; do echo "HDFS en safe mode, esperando..."; sleep 5; done
sleep 5

log "3. Batch: HDFS raw/processed/models, variables y modelos (RF y GBT)"
spark-submit --master "local[2]" --driver-memory 3g \
  --conf spark.network.timeout=800s --conf spark.executor.heartbeatInterval=60s \
  --conf spark.rpc.askTimeout=600s --conf spark.driver.maxResultSize=1g \
  src/spark/batch.py

log "4. Tópicos de Kafka"
python3 src/spark/topicos.py

log "5. Streaming (Spark Structured Streaming) + productor que reproduce 2025-2026"
rm -f data/alertas.csv data/alertas_historial.csv
spark-submit --master "local[2]" --driver-memory 2g \
  --conf spark.network.timeout=800s --conf spark.executor.heartbeatInterval=60s \
  --conf spark.jars.ivy=/root/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.ui.port=4041 src/spark/streaming.py &
STREAM=$!
sleep 40
python3 src/spark/productor.py
log "Reproducción terminada. El streaming sigue activo (Ctrl+C o docker compose down para salir)."
wait $STREAM
