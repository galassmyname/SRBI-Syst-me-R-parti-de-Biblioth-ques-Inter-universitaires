"""Consommateur Kafka : l'historique du réseau SRBI.

    python historique.py            -> groupe "historique" : reprend là où il s'était arrêté
    python historique.py --rejouer  -> nouveau groupe : relit TOUT depuis le début

C'est la grande différence avec RabbitMQ : lire un événement Kafka ne le
supprime pas. Chaque groupe de consommateurs a sa propre position (offset).
"""

import json
import sys
import uuid

from kafka import KafkaConsumer

replay = "--rejouer" in sys.argv
group = f"historique-replay-{uuid.uuid4().hex[:6]}" if replay else "historique"

consumer = KafkaConsumer(
    "srbi.events",
    bootstrap_servers="localhost:9092",
    group_id=group,
    auto_offset_reset="earliest",  # nouveau groupe : commencer au tout début
    enable_auto_commit=True,  # enregistre la position (offset) régulièrement
    value_deserializer=lambda v: json.loads(v),
)

print(f"Groupe : {group}. En attente d'événements (Ctrl+C pour arrêter)...\n")
try:
    for record in consumer:
        e = record.value
        p = e["payload"]
        if "global_student_id" in p:   # événement d'emprunt / de quota
            detail = f"étudiant={p['global_student_id'][:8]}  statut={p.get('status', '-')}"
        else:                          # événement de catalogue (étape 10)
            detail = f"livre=« {p.get('title', '?')} »  " + \
                     (f"exemplaire={p['copy_code']}" if "copy_code" in p else "")
        print(f"[partition {record.partition} | offset {record.offset:>3}] "
              f"{e['occurred_at'][11:19]}  {e['type']:<26} univ={p.get('university_code', '-'):<5} "
              f"{detail}")
except KeyboardInterrupt:
    consumer.close()
