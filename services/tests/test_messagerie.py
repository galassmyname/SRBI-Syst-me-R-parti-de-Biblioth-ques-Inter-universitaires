"""Tests de l'architecture événementielle : RabbitMQ, Kafka, Inbox, DLQ (§11.4 à 11.6)."""
import json
import os
import subprocess
import time
import uuid
from datetime import datetime, timezone

import httpx
import pika
import pytest
from kafka import KafkaConsumer

from conftest import UNIVERSITIES, borrow, call, free_copies, return_all, wait_status

UGB = UNIVERSITIES["UGB"]


def envelope(message_type, payload, message_id=None):
    return {"message_id": message_id or str(uuid.uuid4()), "type": message_type,
            "schema_version": 1, "occurred_at": datetime.now(timezone.utc).isoformat(),
            "producer": "pytest", "correlation_id": payload.get("reservation_id", "test"),
            "payload": payload}


@pytest.fixture
def channel():
    connection = pika.BlockingConnection(pika.URLParameters("amqp://srbi:srbi@localhost:5672/%2F"))
    yield connection.channel()
    connection.close()


def send(channel, message):
    channel.basic_publish("srbi.commands", "UGB", json.dumps(message).encode(),
                          pika.BasicProperties(delivery_mode=2, message_id=message["message_id"]))


def dlq_count(channel) -> int:
    return channel.queue_declare("srbi.dlq", passive=True).method.message_count


def test_doublon_ignore_par_l_inbox(channel):
    copy = free_copies("UGB")[0]
    reservation_id = f"pytest-doublon-{uuid.uuid4().hex[:8]}"
    message = envelope("loan.create", {"reservation_id": reservation_id,
                                       "copy_id": copy["copy_id"], "global_student_id": "pytest"})
    send(channel, message)
    send(channel, message)  # exactement le même message
    time.sleep(3)
    loans = [l for l in httpx.get(f"{UGB}/api/v1/loans", params={"student": "pytest"}).json()
             if l["reservation_id"] == reservation_id]
    assert len(loans) == 1


def test_commande_inconnue_part_en_dlq(channel):
    before = dlq_count(channel)
    send(channel, envelope("loan.inconnue", {"reservation_id": "pytest-dlq"}))
    time.sleep(3)
    assert dlq_count(channel) == before + 1


def test_message_illisible_part_en_dlq(channel):
    before = dlq_count(channel)
    channel.basic_publish("srbi.commands", "UGB", b"{pas du json",
                          pika.BasicProperties(delivery_mode=2))
    time.sleep(3)
    assert dlq_count(channel) == before + 1


def test_evenements_publies_dans_kafka():
    """Un emprunt produit ses événements dans srbi.events, avec la bonne clé (l'étudiant)."""
    return_all("etudiant1")
    r = borrow("etudiant1", "UCAD", free_copies("UCAD")[0]["copy_id"]).json()
    wait_status(r["id"], "etudiant1", {"COMMITTED"})

    consumer = KafkaConsumer("srbi.events", bootstrap_servers="localhost:9092",
                             group_id=f"pytest-{uuid.uuid4().hex[:6]}",  # nouveau groupe = tout relire
                             auto_offset_reset="earliest", consumer_timeout_ms=5000,
                             value_deserializer=lambda v: json.loads(v))
    types, keys, versions = set(), set(), set()
    for record in consumer:
        if record.value["correlation_id"] == r["id"]:
            types.add(record.value["type"])
            keys.add(record.key.decode())
            versions.add(record.value["schema_version"])
    consumer.close()
    return_all("etudiant1")

    assert {"LoanReservationCreated", "QuotaReserved", "LoanReservationCommitted"} <= types
    assert versions == {1}  # chaque événement porte sa version de schéma
    assert len(keys) == 1  # tous les événements d'un étudiant ont la même clé -> même partition


def test_supervision_voit_les_brokers():
    network = call("GET", "/admin/network", user="admin-srbi").json()
    assert network["rabbitmq"]["up"] and network["kafka"]["up"]
    queues = {q["name"]: q for q in network["rabbitmq"]["queues"]}
    assert queues["univ.ugb.commands"]["consumers"] >= 1
    groups = {g["group"] for g in network["kafka"]["groups"]}
    assert {"univ-ugb-referentiel", "univ-ucad-referentiel", "univ-uadb-referentiel"} <= groups


@pytest.mark.skipif(os.environ.get("SRBI_DOCKER_TESTS") != "1",
                    reason="arrête PostgreSQL : lancer avec SRBI_DOCKER_TESTS=1")
def test_retry_apres_panne_de_la_base(channel):
    copy = free_copies("UGB")[0]
    reservation_id = f"pytest-retry-{uuid.uuid4().hex[:8]}"
    before = dlq_count(channel)
    subprocess.run(["docker", "stop", "srbi-postgres"], check=True, capture_output=True)
    try:
        send(channel, envelope("loan.create", {"reservation_id": reservation_id,
                                               "copy_id": copy["copy_id"],
                                               "global_student_id": "pytest"}))
        time.sleep(8)
    finally:
        subprocess.run(["docker", "start", "srbi-postgres"], check=True, capture_output=True)
    time.sleep(12)
    proof = httpx.get(f"{UGB}/api/v1/internal/reservations/{reservation_id}/proof").json()
    assert proof["found"] is True
    assert dlq_count(channel) == before
