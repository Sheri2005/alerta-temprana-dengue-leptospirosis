# Alerta temprana de brotes post-inundación · dengue y leptospirosis (Ecuador)

Sistema de procesamiento masivo que integra datos epidemiológicos del Ministerio de Salud Pública (MSP),
lluvia (CHIRPS), clima (ERA5 vía Open-Meteo) y agua superficial (Sentinel-1) para estimar, por provincia y
semana epidemiológica, el riesgo de brote de dengue y leptospirosis con **2 a 4 semanas de anticipación**, y
ordenar las provincias según la prioridad de intervención.

> Proyecto final de UCOM1358 Procesamiento Masivo de Datos (Universidad Espíritu Santo).
> Autores: Maximilian Rivas y Matías Sánchez. Prototipo académico: no reemplaza la vigilancia oficial del MSP.

## Arquitectura

```
Fuentes reales ──> ingesta (Python) ──> data/historico.csv ──> HDFS /raw (Parquet + archivos fuente)
                                                │
                                                ├─> Spark batch: variables, canal endémico, RF y GBT (MLlib)
                                                │      └─> HDFS /processed (Parquet por año y semana) y /models
                                                └─> productor Kafka (reproduce 2025-2026 como si fuera en vivo)
                                                       ├─ casos-reportados ─┐
                                                       └─ clima ────────────┴─> Spark Structured Streaming
                                                                                   └─> alertas-riesgo ─> Dashboard
```

| Servicio | Imagen | Puerto |
| --- | --- | --- |
| namenode / datanode (HDFS) | apache/hadoop:3.4.1 | 9870 (web), 9864 |
| kafka (modo KRaft, sin ZooKeeper) | apache/kafka:3.9.0 | interno 9092 |
| spark (ingesta, batch, streaming y productor) | apache/spark:3.5.3 + Python | 4040 (batch), 4041 (streaming) |
| dashboard (Streamlit) | misma imagen | 8501 |

## Despliegue (un solo comando)

**Requisitos:** Docker Desktop (en Windows con WSL2), al menos 8 GB de RAM asignados a Docker e internet la
primera vez (descarga las imágenes y el conector de Kafka para Spark).

```powershell
git clone <url-de-este-repositorio>
cd <carpeta-del-repositorio>
docker compose up --build
```

El repositorio ya incluye los datos reales procesados (casos extraídos de las gacetas, clima, lluvia y agua de
Earth Engine), así que no hace falta volver a descargar nada. El flujo completo tarda unos **15 a 30 minutos**:

1. **Ingesta:** integra las fuentes en `data/historico.csv` (unos segundos).
2. **Espera de HDFS:** incluye la salida del *safe mode* tras un reinicio.
3. **Batch:** sube los datos a `/raw`, calcula las variables, escribe `/processed` en Parquet particionado por año y
   semana, y entrena Random Forest y GBT (5 a 15 minutos). Al terminar imprime líneas como
   `[dengue] RF: umbral=0.45 recall=0.694 f1=0.644 auc=0.777`.
4. **Tópicos de Kafka:** `casos-reportados`, `clima` y `alertas-riesgo`.
5. **Streaming:** Spark Structured Streaming consume los dos primeros tópicos, aplica el modelo y publica en
   `alertas-riesgo`; el productor reproduce 2025-2026 semana por semana.

| Qué ver | Dónde |
| --- | --- |
| Dashboard | http://localhost:8501 |
| HDFS (Utilities → Browse the file system) | http://localhost:9870 |
| Spark UI del batch / del streaming | http://localhost:4040 · http://localhost:4041 |
| Mensajes de Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alertas-riesgo --from-beginning --max-messages 5` |
| Avance del flujo (desde otra terminal) | `docker compose logs spark \| Select-String "=====\|\] RF:\|\] GBT:"` (PowerShell) |

Detener: `docker compose down` · Borrar también HDFS: `docker compose down -v`.

Consejo: si la consola se llena de registros, presiona **d** (*detach*) en la ventana de `docker compose up`; los
contenedores siguen funcionando y el proceso avanza más rápido.

### Repetir la ingesta desde cero (opcional)

```powershell
docker compose run --rm spark python3 src/ingesta/clima.py         # ERA5 (Open-Meteo)
docker compose run --rm spark python3 src/ingesta/gacetas_msp.py   # descarga de las 614 gacetas PDF del MSP
docker compose run --rm spark python3 src/ingesta/extraer_msp.py   # lectura de tablas de los PDF (~15 min)
docker compose run --rm spark python3 src/ingesta/geo.py           # límites provinciales
docker compose run --rm spark python3 src/ingesta/integrar.py      # data/historico.csv
```

El sitio del MSP puede bloquear temporalmente las descargas masivas; `gacetas_msp.py` no vuelve a bajar lo que ya
existe y fusiona su manifiesto con el anterior.

## Datos y fecha de corte

| Variable | Fuente | Cómo se obtiene |
| --- | --- | --- |
| Casos de dengue | Gacetas de enfermedades transmitidas por vectores (MSP) | `gacetas_msp.py` descarga cada PDF y lo registra en `data/raw/msp/manifiesto.csv`; `extraer_msp.py` lee las tablas por coordenadas con pdfplumber y compara la suma de provincias con el total del MSP |
| Casos de leptospirosis | Gacetas de eventos zoonóticos (MSP) | Igual que dengue (2020-2022 por patrón de nombre de archivo) |
| Lluvia (rezagos 1-4 y acumulada) | CHIRPS v2.0 diario en Google Earth Engine | `gee/agua_sentinel1.js`: suma semanal promediada en la provincia; si falta, ERA5 |
| Temperatura y humedad | ERA5 vía Open-Meteo | `clima.py`: media semanal en la capital provincial |
| % de agua estancada | Sentinel-1 GRD (VH) en Google Earth Engine | `gee/agua_sentinel1.js` (ver abajo) |
| Densidad poblacional | INEC, Censo 2022 | `config/provincias.csv` |
| Límites provinciales | geoBoundaries ECU ADM1 | `geo.py` → `data/provincias.geojson` |

**Fecha de corte de los datos del MSP: 14 de diciembre de 2026** (columna `descargado` del manifiesto). Los datos
del MSP son preliminares y pueden cambiar en revisiones posteriores. Se leyeron 571 gacetas con tabla por
provincia; en 406 la suma de provincias coincide exactamente con el total publicado. Las semanas que no se
pudieron leer quedan sin dato (nunca se imputan como cero).

### Sentinel-1 y CHIRPS (Earth Engine)

1. Abrir https://code.earthengine.google.com con un proyecto de Google Cloud registrado para uso no comercial
   (nivel «Comunidad», gratuito), pegar `gee/agua_sentinel1.js` y pulsar **Run**. Se dibuja el mapa de agua de
   marzo de 2023.
2. En la pestaña **Tasks**, ejecutar las 7 exportaciones `agua_sentinel1_2020` … `agua_sentinel1_2026` (llegan a
   Google Drive, carpeta `alerta_temprana`).
3. Copiar los CSV en `data/raw/gee/`; `integrar.py` los une solo. (Los del corte actual ya están en el repositorio.)

Método: compuesto de 12 días en VH, agua si VH < -20 dB, excluyendo agua permanente (JRC GSW ≥ 50 %) y pendientes
mayores de 5° (SRTM).

## Modelo

- **Brote:** casos semanales > canal endémico (media + 2 desviaciones estándar de la misma provincia, enfermedad
  y semana en 2020-2024; cada año de entrenamiento se compara con los demás años).
- **Etiqueta:** brote en alguna de las semanas t+2 a t+4.
- **Variables:** lluvia de 1 a 4 semanas antes y acumulada, % de agua (actual y semana anterior), temperatura,
  humedad, casos de 1 a 4 semanas antes y su tendencia, densidad y estacionalidad.
- **Algoritmos (Spark MLlib):** Random Forest y Gradient-Boosted Trees con pesos de clase; línea base: «la semana
  anterior ya superó el canal».
- **Validación temporal:** ajuste 2020-2023 → validación 2024 (umbral que maximiza F2) → modelo final 2020-2024 →
  prueba 2025-2026. Nunca se usan particiones aleatorias.

### Resultados en la prueba 2025-2026

| Enfermedad | Modelo | Recall | Precisión | F1 | AUC |
| --- | --- | --- | --- | --- | --- |
| Dengue | Línea base | 0,574 | 0,720 | 0,639 | 0,723 |
| Dengue | **Random Forest** | **0,694** | 0,600 | **0,644** | **0,777** |
| Dengue | GBT | 0,707 | 0,543 | 0,614 | 0,751 |
| Leptospirosis | Línea base | 0,276 | 0,473 | 0,349 | 0,576 |
| Leptospirosis | **Random Forest** | **0,865** | 0,340 | **0,488** | **0,629** |
| Leptospirosis | GBT | 0,932 | 0,294 | 0,448 | 0,608 |

Se prioriza el **recall** porque en salud pública no detectar un brote cuesta mucho más que una alerta de más.
En leptospirosis, la lluvia acumulada y el agua de Sentinel-1 están entre las variables más importantes.

## Evidencias

Las capturas del sistema en funcionamiento están en [`docs/capturas`](docs/capturas) y se describen en
[`docs/EVIDENCIAS.md`](docs/EVIDENCIAS.md).

## Estructura

```
docker-compose.yml  Dockerfile  config/provincias.csv  gee/agua_sentinel1.js
src/run.sh                 orquestación del flujo completo (lo ejecuta el contenedor spark)
src/comun.py               provincias, nombres y calendario epidemiológico
src/ingesta/               clima, lluvia, gacetas_msp, extraer_msp, geo, integrar
src/spark/                 batch.py, topicos.py, productor.py, streaming.py
src/dashboard/app.py       tablero en Streamlit
data/raw/                  datos de entrada procesados (los PDF del MSP no se suben)
docs/                      evidencias y capturas
```
