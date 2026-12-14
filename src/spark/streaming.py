"""Spark Structured Streaming: casos-reportados + clima (Kafka) -> riesgo -> alertas-riesgo (Kafka).

Cada micro-lote guarda los mensajes en HDFS /raw/stream, reconstruye por provincia y enfermedad las
variables del modelo (rezagos de 1 a 4 semanas) con la historia recibida, aplica el modelo elegido en
la validación 2024 (data/modelo_stream.json) y publica la alerta de la última semana recibida.
Nivel: alto si la probabilidad supera el umbral de decisión; medio si supera la mitad del umbral.
"""
from __future__ import annotations

import json
import math
import os

from pyspark.ml.classification import GBTClassificationModel, RandomForestClassificationModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
KAFKA = os.environ.get("KAFKA", "kafka:9092")
DATOS = "/app/data"

s = (SparkSession.builder.appName("Alerta temprana - streaming")
     .config("spark.sql.shuffle.partitions", "4").getOrCreate())
s.sparkContext.setLogLevel("WARN")
cfg = json.load(open(f"{DATOS}/modelo_stream.json", encoding="utf-8"))
VARIABLES = cfg["variables"]
CLASES = {"RF": RandomForestClassificationModel, "GBT": GBTClassificationModel}
MODELOS = {e: (CLASES[m["tipo"]].load(f"{HDFS}/models/{e}_{m['tipo']}"), m["umbral"], m["tipo"])
           for e, m in cfg["modelos"].items()}
CANAL = s.read.parquet(HDFS + "/processed/semanal").filter("anio between 2020 and 2024") \
    .groupBy("provincia", "enfermedad", "semana").agg(F.avg("casos").alias("media_hist"))

ESQUEMA = ("provincia string, enfermedad string, fecha string, anio int, semana int, origen string, casos double, "
           "lluvia double, agua double, temperatura double, humedad double, densidad double")


def procesar(lote, epoca):
    if lote.isEmpty():
        return
    lote.select("topic", "r.*").write.mode("append").parquet(HDFS + "/raw/stream")
    d = (s.read.parquet(HDFS + "/raw/stream")
         .groupBy("provincia", "enfermedad", "fecha", "anio", "semana", "origen")
         .agg(*[F.max(c).alias(c) for c in ["casos", "lluvia", "agua", "temperatura", "humedad", "densidad"]])
         .withColumn("fecha", F.to_date("fecha")))
    w = Window.partitionBy("provincia", "enfermedad").orderBy("fecha")
    d = d.withColumn("sem_sin", F.sin(2 * math.pi * F.col("semana") / 52.18)) \
         .withColumn("sem_cos", F.cos(2 * math.pi * F.col("semana") / 52.18))
    for i in range(1, 5):
        d = d.withColumn(f"lluvia_{i}", F.lag("lluvia", i).over(w)).withColumn(f"casos_{i}", F.lag("casos", i).over(w))
    d = d.withColumn("lluvia_acum_4", sum(F.col(f"lluvia_{i}") for i in range(1, 5))) \
         .withColumn("agua_1", F.lag("agua", 1).over(w)) \
         .withColumn("casos_tend", F.col("casos_1") - F.col("casos_2"))
    ultima = d.withColumn("rn", F.row_number().over(w.orderBy(F.desc("fecha")))).filter("rn = 1")
    ultima = VectorAssembler(inputCols=VARIABLES, outputCol="features", handleInvalid="skip").transform(ultima)
    salida = None
    for enf, (modelo, umbral, tipo) in MODELOS.items():
        a = (modelo.transform(ultima.filter(F.col("enfermedad") == enf))
             .withColumn("riesgo", F.round(vector_to_array("probability")[1], 4))
             .withColumn("umbral", F.lit(umbral)).withColumn("modelo", F.lit(tipo)))
        salida = a if salida is None else salida.unionByName(a)
    if salida is None:
        return
    salida = (salida.join(CANAL, ["provincia", "enfermedad", "semana"], "left")
              .withColumn("nivel", F.when(F.col("riesgo") >= F.col("umbral"), "alto")
                          .when(F.col("riesgo") >= F.col("umbral") / 2, "medio").otherwise("bajo"))
              .withColumn("semana_objetivo", F.concat(F.lit("SE "), F.col("semana") + 2, F.lit(" a "), F.col("semana") + 4))
              .withColumn("emitida", F.current_timestamp().cast("string"))
              .select("provincia", "enfermedad", F.col("fecha").cast("string").alias("fecha"), "anio", "semana",
                      "semana_objetivo", "origen", "casos", "lluvia", "agua", "riesgo", "umbral", "nivel", "modelo",
                      "media_hist", "emitida"))
    salida.select(F.col("provincia").alias("key"), F.to_json(F.struct("*")).alias("value")) \
        .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", "alertas-riesgo").save()
    pdf = salida.toPandas().sort_values("riesgo", ascending=False)
    pdf.to_csv(f"{DATOS}/alertas.tmp", index=False)
    os.replace(f"{DATOS}/alertas.tmp", f"{DATOS}/alertas.csv")
    hist = f"{DATOS}/alertas_historial.csv"
    pdf.to_csv(hist, mode="a", header=not os.path.exists(hist), index=False)
    print(f"[lote {epoca}] {len(pdf)} alertas, semana {pdf.fecha.max()}, altas={int((pdf.nivel == 'alto').sum())}",
          flush=True)


(s.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
 .option("subscribe", "casos-reportados,clima").option("startingOffsets", "earliest").load()
 .select("topic", F.from_json(F.col("value").cast("string"), ESQUEMA).alias("r"))
 .writeStream.option("checkpointLocation", HDFS + "/models/checkpoint_streaming")
 .trigger(processingTime="10 seconds").foreachBatch(procesar).start().awaitTermination())
