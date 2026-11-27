"""Messagerie du SRBI : enveloppe, Outbox, Inbox, RabbitMQ et Kafka.

Ce fichier est IDENTIQUE dans le service université et dans le service de
coordination.
"""

import json
import logging
import threading
import time
from datetime import datetime, timezone
from uuid import uuid4

import pika
from kafka import KafkaProducer
from sqlalchemy import DateTime, String, Text, select
from sqlalchemy.orm import Mapped, mapped_column

from .config import KAFKA_BOOTSTRAP, RABBITMQ_URL, SERVICE_NAME
from .db import Base, SessionLocal

log = logging.getLogger("messaging")

# ---------- Noms des exchanges, files et topics ----------
COMMANDS_EXCHANGE = "srbi.commands"  # coordination -> universités
REPLIES_EXCHANGE = "srbi.replies"  # universités -> coordination
DEAD_LETTER_EXCHANGE = "srbi.dlx"
DEAD_LETTER_QUEUE = "srbi.dlq"
EVENTS_TOPIC = "srbi.events"  # topic Kafka des événements métier
UNIVERSITY_CODES = ["UGB", "UCAD", "UADB"]
REPLIES_QUEUE = "coordination.replies"


def university_queue(code: str) -> str:
    return f"univ.{code.lower()}.commands"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ---------- Tables Outbox et Inbox ----------
class OutboxEvent(Base):
    __tablename__ = "outbox_events"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)  # = message_id
    destination: Mapped[str] = mapped_column(String(10))  # "rabbitmq" ou "kafka"
    target: Mapped[str] = mapped_column(String(100))  # exchange ou topic
    routing_key: Mapped[str] = mapped_column(String(100))  # clé RabbitMQ ou clé Kafka
    message_type: Mapped[str] = mapped_column(String(100))
    body: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    message_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    message_type: Mapped[str] = mapped_column(String(100))
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )


def add_to_outbox(
    session,
    *,
    destination: str,
    target: str,
    routing_key: str,
    message_type: str,
    payload: dict,
    correlation_id: str,
) -> str:
    """Écrit un message dans l'outbox. Il partira au COMMIT de la session."""
    message_id = str(uuid4())
    envelope = {
        "message_id": message_id,
        "type": message_type,
        "schema_version": 1,
        "occurred_at": utcnow().isoformat(),
        "producer": SERVICE_NAME,
        "correlation_id": correlation_id,
        "payload": payload,
    }
    session.add(
        OutboxEvent(
            id=message_id,
            destination=destination,
            target=target,
            routing_key=routing_key,
            message_type=message_type,
            body=json.dumps(envelope, default=str),
        )
    )
    return message_id


# ---------- Topologie RabbitMQ ----------
def declare_topology(channel) -> None:
    """Crée exchanges et files s'ils n'existent pas (sans risque si déjà là)."""
    channel.exchange_declare(DEAD_LETTER_EXCHANGE, "fanout", durable=True)
    channel.queue_declare(DEAD_LETTER_QUEUE, durable=True)
    channel.queue_bind(DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE)

    args = {"x-dead-letter-exchange": DEAD_LETTER_EXCHANGE}
    channel.exchange_declare(COMMANDS_EXCHANGE, "direct", durable=True)
    for code in UNIVERSITY_CODES:
        channel.queue_declare(university_queue(code), durable=True, arguments=args)
        channel.queue_bind(university_queue(code), COMMANDS_EXCHANGE, routing_key=code)

    channel.exchange_declare(REPLIES_EXCHANGE, "direct", durable=True)
    channel.queue_declare(REPLIES_QUEUE, durable=True, arguments=args)
    channel.queue_bind(REPLIES_QUEUE, REPLIES_EXCHANGE, routing_key="coordination")


def rabbit_connection():
    return pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))


# ---------- Le relais Outbox ----------
class OutboxRelay(threading.Thread):
    """Lit l'outbox toutes les secondes et publie ce qui n'est pas encore parti."""

    def __init__(self):
        super().__init__(daemon=True, name="outbox-relay")
        self.channel = None
        self.producer = None

    def connect(self):
        if self.channel is None:
            connection = rabbit_connection()
            self.channel = connection.channel()
            declare_topology(self.channel)
            self.channel.confirm_delivery()  # RabbitMQ confirme chaque publication
        if self.producer is None:
            self.producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")

    def publish(self, event: OutboxEvent) -> None:
        if event.destination == "rabbitmq":
            self.channel.basic_publish(
                exchange=event.target,
                routing_key=event.routing_key,
                body=event.body.encode(),
                properties=pika.BasicProperties(
                    delivery_mode=2,  # message persistant : survit à un redémarrage
                    message_id=event.id,
                    type=event.message_type,
                    content_type="application/json",
                ),
                mandatory=True,
            )
        else:
            # La clé (ex. l'id étudiant) garantit l'ordre des événements d'un même étudiant.
            future = self.producer.send(
                event.target, key=event.routing_key.encode(), value=event.body.encode()
            )
            future.get(timeout=10)  # attend l'accusé de Kafka

    def run(self):
        while True:
            try:
                self.connect()
                with SessionLocal() as session:
                    events = session.scalars(
                        select(OutboxEvent)
                        .where(OutboxEvent.published_at.is_(None))
                        .order_by(OutboxEvent.created_at)
                        .limit(50)
                        .with_for_update(skip_locked=True)
                    ).all()
                    for event in events:
                        self.publish(event)
                        event.published_at = utcnow()
                        log.info(
                            "publié %s -> %s", event.message_type, event.destination
                        )
                    session.commit()
                time.sleep(1)
            except Exception as exc:  # broker ou base indisponible : on réessaie
                log.warning("relais outbox en attente (%s), nouvel essai dans 3 s", exc)
                self.channel = None
                self.producer = None
                time.sleep(3)


# ---------- Le consommateur RabbitMQ (avec Inbox) ----------
class RabbitConsumer(threading.Thread):
    """Écoute une file RabbitMQ et appelle handler(session, envelope) pour chaque message."""

    def __init__(self, queue: str, handler):
        super().__init__(daemon=True, name=f"consumer-{queue}")
        self.queue = queue
        self.handler = handler

    def on_message(self, channel, method, properties, body):
        envelope = json.loads(body)
        message_id = envelope["message_id"]
        with SessionLocal() as session:
            try:
                if session.get(ProcessedEvent, message_id):
                    log.info("doublon ignoré : %s %s", envelope["type"], message_id)
                    channel.basic_ack(method.delivery_tag)
                    return
                self.handler(session, envelope)
                # Le traitement ET la trace « déjà traité » sont validés ensemble.
                session.add(
                    ProcessedEvent(message_id=message_id, message_type=envelope["type"])
                )
                session.commit()
                channel.basic_ack(
                    method.delivery_tag
                )  # on retire le message de la file
                log.info("traité : %s", envelope["type"])
            except Exception:
                session.rollback()
                log.exception("échec du traitement, message envoyé en DLQ")
                channel.basic_nack(method.delivery_tag, requeue=False)

    def run(self):
        while True:
            try:
                connection = rabbit_connection()
                channel = connection.channel()
                declare_topology(channel)
                channel.basic_qos(prefetch_count=1)  # un message à la fois
                channel.basic_consume(self.queue, self.on_message)
                log.info("à l'écoute de la file %s", self.queue)
                channel.start_consuming()
            except Exception as exc:
                log.warning("consommateur en attente (%s), nouvel essai dans 3 s", exc)
                time.sleep(3)
