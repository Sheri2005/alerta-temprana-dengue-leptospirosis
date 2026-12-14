# Evidencias del sistema en funcionamiento

Capturas tomadas el 14 de diciembre de 2026 con `docker compose up` en una PC con Windows y Docker Desktop.

| N.º | Captura | Archivo |
| --- | --- | --- |
| 1 | Clúster levantado en Docker (`docker compose ps`, cinco servicios activos) | [cap1_docker.png](capturas/cap1_docker.png) |
| 2 | Interfaz web de HDFS con las zonas `/raw`, `/processed` y `/models` | [cap2_hdfs.png](capturas/cap2_hdfs.png) |
| 3 | Tópicos de Kafka y mensajes del tópico `alertas-riesgo` | [cap3_kafka.png](capturas/cap3_kafka.png) |
| 4 | Spark UI con los jobs del proceso batch | [cap4_spark.png](capturas/cap4_spark.png) |
| 5 | Mapa de agua estancada con Sentinel-1 en Google Earth Engine (marzo de 2023) | [cap5_gee.png](capturas/cap5_gee.png) |
| 6 | Métricas de Random Forest y GBT en la prueba 2025-2026 | [cap6_metricas.png](capturas/cap6_metricas.png) |
| 7 | Dashboard final: mapa de riesgo y ranking de intervención | [cap7_dashboard.png](capturas/cap7_dashboard.png) |

Cómo reproducirlas:

1. `docker compose ps`
2. http://localhost:9870 → Utilities → Browse the file system
3. `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list` y
   `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alertas-riesgo --from-beginning --max-messages 5`
4. http://localhost:4040 mientras corre el batch (o http://localhost:4041 durante el streaming)
5. `gee/agua_sentinel1.js` en el editor de Earth Engine
6. Generada a partir de `data/metrics.json`
7. http://localhost:8501
