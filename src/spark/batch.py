"""Proceso batch (Spark): limpieza, integración, variables, canal endémico y modelos.

Entrada : data/historico.csv (provincia x enfermedad x semana epidemiológica, datos reales)
Salidas :
  HDFS /raw/historico              copia íntegra de la entrada (Parquet)
  HDFS /raw/fuentes/...            CSV de cada fuente (clima, lluvia, agua, casos MSP, manifiesto)
  HDFS /processed/semanal          variables por semana, particionado por anio y semana (Parquet)
  HDFS /models/<enfermedad>_<RF|GBT> modelos MLlib entrenados con 2020-2024
  data/metrics.json                métricas de prueba (2025-2026) y umbrales elegidos

Diseño de la validación (temporal, sin partición aleatoria):
  - Canal endémico: media + 2 desviaciones estándar de los casos de la misma provincia, enfermedad y SE
    en 2020-2024 (años de entrenamiento). Brote = casos > canal.
  - Etiqueta: hay brote en alguna de las semanas t+2, t+3 o t+4 (horizonte de 2 a 4 semanas).
  - Ajuste de hiperparámetros y umbral: entrenar con 2020-2023, validar con 2024.
  - Modelo final: 2020-2024 (solo filas cuyo horizonte termina antes de 2025). Prueba: 2025-2026.
  - El umbral de decisión se elige en validación para maximizar F2 (pondera el recall el doble que la precisión).
"""
from __future__ import annotations

import json
import math
import os
import sys

from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
DATOS = os.environ.get("DATOS_DIR", "/app/data")
ENFERMEDADES = ["dengue", "leptospirosis"]
BASE_VARS = ["temperatura", "humedad", "densidad", "sem_sin", "sem_cos"]


def sesion():
    s = (SparkSession.builder.appName("Alerta temprana - batch")
         .config("spark.sql.session.timeZone", "America/Guayaquil")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    s.sparkContext.setLogLevel("WARN")  # el registro INFO de Spark satura la consola y frena el proceso
    return s


def crear_zonas(s):
    fs = s._jvm.org.apache.hadoop.fs.FileSystem.get(s._jvm.java.net.URI(HDFS), s._jsc.hadoopConfiguration())
    for zona in ["/raw", "/processed", "/models"]:
        fs.mkdirs(s._jvm.org.apache.hadoop.fs.Path(zona))
    return fs


def subir_fuentes(s, fs):
    """Copia a HDFS /raw los archivos crudos de cada fuente (trazabilidad de la ingesta)."""
    raw = os.path.join(DATOS, "raw")
    for raiz, _, archivos in os.walk(raw):
        for a in archivos:
            if a.endswith((".csv", ".pdf")):
                local = os.path.join(raiz, a)
                destino = "/raw/fuentes/" + os.path.relpath(local, raw).replace(os.sep, "/")
                ruta = s._jvm.org.apache.hadoop.fs.Path(destino)
                if a.endswith(".pdf") and fs.exists(ruta):
                    continue  # las gacetas no cambian: no se vuelven a subir
                fs.copyFromLocalFile(False, True, s._jvm.org.apache.hadoop.fs.Path("file://" + local), ruta)


def variables(d):
    """Rezagos de 1 a 4 semanas, canal endémico, brote y etiqueta a 2-4 semanas."""
    w = Window.partitionBy("provincia", "enfermedad").orderBy("fecha")
    d = d.withColumn("sem_sin", F.sin(2 * math.pi * F.col("semana") / 52.18)) \
         .withColumn("sem_cos", F.cos(2 * math.pi * F.col("semana") / 52.18))
    for i in range(1, 5):
        d = d.withColumn(f"lluvia_{i}", F.lag("lluvia", i).over(w)) \
             .withColumn(f"casos_{i}", F.lag("casos", i).over(w))
    d = d.withColumn("lluvia_acum_4", sum(F.col(f"lluvia_{i}") for i in range(1, 5))) \
         .withColumn("agua_1", F.lag("agua", 1).over(w)) \
         .withColumn("casos_tend", F.col("casos_1") - F.col("casos_2"))

    # Canal endémico por provincia, enfermedad y SE con los años de referencia 2020-2024.
    # Cada año de entrenamiento se compara con los OTROS años (se excluye a sí mismo): si se incluyera,
    # con 5 años ningún valor podría superar media + 2 DE. Los años de prueba usan los 5 años completos.
    ref = (d.filter("anio between 2020 and 2024 and casos is not null")
           .groupBy("provincia", "enfermedad", "semana")
           .agg(F.count("casos").alias("n_ref"), F.sum("casos").alias("s1"), F.sum(F.col("casos") ** 2).alias("s2")))
    d = d.join(ref, ["provincia", "enfermedad", "semana"], "left")
    propio = F.col("anio").between(2020, 2024) & F.col("casos").isNotNull()
    d = (d.withColumn("n_c", F.when(propio, F.col("n_ref") - 1).otherwise(F.col("n_ref")))
          .withColumn("s1_c", F.when(propio, F.col("s1") - F.col("casos")).otherwise(F.col("s1")))
          .withColumn("s2_c", F.when(propio, F.col("s2") - F.col("casos") ** 2).otherwise(F.col("s2")))
          .withColumn("media_canal", F.col("s1_c") / F.col("n_c"))
          .withColumn("de_canal", F.sqrt(F.greatest(F.lit(0.0),
                      (F.col("s2_c") - F.col("n_c") * F.col("media_canal") ** 2) / (F.col("n_c") - 1))))
          .withColumn("canal", F.col("media_canal") + 2 * F.col("de_canal"))
          .withColumn("anios_canal", F.col("n_c"))
          .drop("n_ref", "s1", "s2", "n_c", "s1_c", "s2_c"))
    # Con menos de 3 años de referencia el canal no es confiable: no se etiqueta.
    d = d.withColumn("brote", F.when((F.col("anios_canal") >= 3) & F.col("casos").isNotNull(),
                                     (F.col("casos") > F.col("canal")).cast("double")))
    for i in (2, 3, 4):
        d = d.withColumn(f"brote_{i}", F.lead("brote", i).over(w))
    d = d.withColumn("label", F.greatest("brote_2", "brote_3", "brote_4")) \
         .withColumn("fecha_horizonte", F.lead("fecha", 4).over(w)) \
         .withColumn("canal_1", F.lag("canal", 1).over(w))
    return d


def columnas_modelo(d):
    cols = BASE_VARS + [f"lluvia_{i}" for i in range(1, 5)] + [f"casos_{i}" for i in range(1, 5)] + ["lluvia_acum_4", "casos_tend"]
    if d.filter("agua is not null").limit(1).count():
        cols += ["agua", "agua_1"]
    else:
        print("AVISO: sin datos de Sentinel-1; el modelo se entrena sin 'agua'", flush=True)
    return cols


def con_pesos(d):
    """Peso de clase inverso a la frecuencia: los brotes son pocos y sin peso el modelo los ignora."""
    pos = d.filter("label = 1").count()
    neg = d.filter("label = 0").count()
    w_pos = neg / pos if pos else 1.0
    return d.withColumn("peso", F.when(F.col("label") == 1, F.lit(w_pos)).otherwise(F.lit(1.0)))


def metricas(pred, umbral):
    p = pred.withColumn("yhat", (F.col("prob") >= umbral).cast("double"))
    c = p.groupBy().agg(
        F.sum(F.expr("CASE WHEN label=1 AND yhat=1 THEN 1 ELSE 0 END")).alias("tp"),
        F.sum(F.expr("CASE WHEN label=0 AND yhat=1 THEN 1 ELSE 0 END")).alias("fp"),
        F.sum(F.expr("CASE WHEN label=1 AND yhat=0 THEN 1 ELSE 0 END")).alias("fn"),
        F.sum(F.expr("CASE WHEN label=0 AND yhat=0 THEN 1 ELSE 0 END")).alias("tn")).first()
    tp, fp, fn, tn = (c[k] or 0 for k in ("tp", "fp", "fn", "tn"))
    rec = tp / (tp + fn) if tp + fn else None
    prec = tp / (tp + fp) if tp + fp else None
    f1 = 2 * prec * rec / (prec + rec) if prec and rec else 0.0
    f2 = 5 * prec * rec / (4 * prec + rec) if prec and rec else 0.0
    auc = None
    if tp + fn and fp + tn:
        auc = BinaryClassificationEvaluator(rawPredictionCol="rawPrediction").evaluate(pred)
    return dict(umbral=round(umbral, 3), recall=rec, precision=prec, f1=f1, f2=f2, auc=auc,
                tp=tp, fp=fp, fn=fn, tn=tn, positivos=tp + fn, n=tp + fp + fn + tn)


def mejor_umbral(pred):
    """Umbral que maximiza F2 en validación (recall prioritario)."""
    pred = pred.cache()
    candidatos = [metricas(pred, u / 100) for u in range(5, 96, 5)]
    pred.unpersist()
    # Una alerta en más de la mitad de las semanas no sirve para priorizar: se descartan esos umbrales.
    utiles = [m for m in candidatos if m["n"] and (m["tp"] + m["fp"]) <= 0.5 * m["n"]] or candidatos
    return max(utiles, key=lambda m: (m["f2"], m["recall"] or 0))["umbral"]


def probabilidad(modelo, d):
    return modelo.transform(d).withColumn("prob", vector_to_array("probability")[1])


def estimadores():
    return {
        "RF": RandomForestClassifier(numTrees=200, maxDepth=8, minInstancesPerNode=5, featureSubsetStrategy="sqrt",
                                     weightCol="peso", seed=42),
        "GBT": GBTClassifier(maxIter=80, maxDepth=4, stepSize=0.05, subsamplingRate=0.8, weightCol="peso", seed=42),
    }


def main():
    s = sesion()
    fs = crear_zonas(s)
    subir_fuentes(s, fs)
    h = s.read.csv(f"file://{DATOS}/historico.csv", header=True, inferSchema=True).withColumn("fecha", F.to_date("fecha"))
    h.write.mode("overwrite").parquet(HDFS + "/raw/historico")

    d = variables(h).cache()
    # coalesce(1): un archivo por partición (año, semana) en lugar de uno por tarea; con miles de
    # archivos pequeños el datanode de un solo nodo se satura.
    d.coalesce(1).write.mode("overwrite").partitionBy("anio", "semana").parquet(HDFS + "/processed/semanal")

    cols = columnas_modelo(d)
    ensamblador = VectorAssembler(inputCols=cols, outputCol="features", handleInvalid="skip")
    resultados, config_stream = [], {"variables": cols, "modelos": {}}
    for enf in ENFERMEDADES:
        x = d.filter(F.col("enfermedad") == enf).dropna(subset=cols + ["label", "fecha_horizonte"])
        x = ensamblador.transform(x).cache()
        ajuste = con_pesos(x.filter("anio between 2020 and 2023 and fecha_horizonte < date'2024-01-01'"))
        valid = x.filter("anio = 2024 and fecha_horizonte < date'2025-01-01'")
        final = con_pesos(x.filter("anio between 2020 and 2024 and fecha_horizonte < date'2025-01-01'"))
        prueba = x.filter("anio >= 2025")
        print(f"[{enf}] ajuste={ajuste.count()} validación={valid.count()} entrenamiento={final.count()} "
              f"prueba={prueba.count()} brotes_prueba={prueba.filter('label=1').count()}", flush=True)
        if final.filter("label=1").count() == 0 or prueba.count() == 0:
            print(f"[{enf}] sin brotes o sin datos de prueba: se omite", flush=True)
            continue

        # Línea base: alerta si los casos de la semana pasada ya superaron su canal endémico.
        base = prueba.withColumn("prob", F.when(F.col("casos_1") > F.col("canal_1"), 1.0).otherwise(0.0)) \
                     .withColumn("rawPrediction", F.array(1 - F.col("prob"), F.col("prob")).cast("array<double>"))
        from pyspark.ml.functions import array_to_vector
        base = base.withColumn("rawPrediction", array_to_vector("rawPrediction"))
        resultados.append(dict(enfermedad=enf, modelo="Base (canal t-1)", **metricas(base, 0.5)))

        mejor = None
        for nombre, est in estimadores().items():
            p_valid = probabilidad(est.fit(ajuste), valid).cache()
            umbral = mejor_umbral(p_valid)
            m_val = metricas(p_valid, umbral)  # modelo que no vio 2024
            modelo = est.fit(final)
            modelo.write().overwrite().save(f"{HDFS}/models/{enf}_{nombre}")
            m = metricas(probabilidad(modelo, prueba), umbral)
            resultados.append(dict(enfermedad=enf, modelo=nombre, f2_validacion=m_val["f2"], **m))
            print(f"[{enf}] {nombre}: umbral={umbral} recall={m['recall']} f1={m['f1']:.3f} auc={m['auc']}", flush=True)
            if mejor is None or m_val["f2"] > mejor[1]:
                mejor = (nombre, m_val["f2"], umbral)
            imp = sorted(zip(cols, modelo.featureImportances.toArray()), key=lambda t: -t[1])[:8]
            resultados[-1]["importancias"] = [(c, round(float(v), 4)) for c, v in imp]
        # El modelo del streaming se elige con la validación 2024, no con la prueba.
        config_stream["modelos"][enf] = {"tipo": mejor[0], "umbral": mejor[2]}

    with open(f"{DATOS}/metrics.json", "w", encoding="utf-8") as f:
        json.dump(resultados, f, indent=2, ensure_ascii=False, default=float)
    with open(f"{DATOS}/modelo_stream.json", "w", encoding="utf-8") as f:
        json.dump(config_stream, f, indent=2, ensure_ascii=False)
    ruta = s._jvm.org.apache.hadoop.fs.Path
    fs.copyFromLocalFile(False, True, ruta(f"file://{DATOS}/modelo_stream.json"), ruta("/models/modelo_stream.json"))
    fs.copyFromLocalFile(False, True, ruta(f"file://{DATOS}/metrics.json"), ruta("/models/metrics.json"))
    print(json.dumps(resultados, indent=2, ensure_ascii=False, default=float))
    s.stop()


if __name__ == "__main__":
    sys.exit(main())
