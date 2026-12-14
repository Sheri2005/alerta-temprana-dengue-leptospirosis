"""Crea los tópicos de Kafka del proyecto (idempotente)."""
from __future__ import annotations

import os
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

SERVIDOR = os.environ.get("KAFKA", "kafka:9092")
TOPICOS = ["casos-reportados", "clima", "alertas-riesgo"]

for intento in range(30):
    try:
        admin = KafkaAdminClient(bootstrap_servers=SERVIDOR, client_id="topicos")
        break
    except NoBrokersAvailable:
        print("Esperando a Kafka...", flush=True)
        time.sleep(5)
else:
    raise SystemExit("Kafka no responde")
for t in TOPICOS:
    try:
        admin.create_topics([NewTopic(t, num_partitions=3, replication_factor=1)])
        print(f"tópico creado: {t}")
    except TopicAlreadyExistsError:
        print(f"tópico existente: {t}")
admin.close()
