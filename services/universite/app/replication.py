"""Étape 11 : réplication des auteurs depuis le référentiel central (Kafka).

Chaque université lit le topic srbi.referentiel avec SON groupe de
consommateurs (univ-ugb-referentiel, univ-ucad-referentiel...). Kafka garde
donc une position (offset) séparée pour chaque université.

Pour chaque événement AuthorCreated / AuthorUpdated :
  1. on compare la version reçue à celle de notre copie locale ;
  2. si elle est plus récente, on met à jour la copie ET le nom recopié dans nos livres ;
  3. on valide la transaction, PUIS on valide l'offset Kafka.

Si le service s'arrête entre 2 et 3, l'événement sera relu au redémarrage :
la comparaison de version le rendra sans effet (consommateur idempotent).
"""
import json
import logging
import threading
import time

from kafka import KafkaConsumer
from sqlalchemy import update

from .config import KAFKA_BOOTSTRAP, UNIVERSITY_CODE
from .db import SessionLocal
from .models import Author, Book

log = logging.getLogger("replication")
REFERENTIEL_TOPIC = "srbi.referentiel"


def apply_author_event(session, envelope) -> str:
    data = envelope["payload"]
    local = session.get(Author, data["id"], with_for_update=True)
    if local is not None and local.version >= data["version"]:
        return "ignoré (version déjà connue)"
    if local is None:
        local = Author(id=data["id"])
        session.add(local)
    local.full_name = data["full_name"]
    local.nationality = data.get("nationality", "")
    local.birth_year = data.get("birth_year")
    local.version = data["version"]
    # Le nom est recopié dans nos livres : on le met à jour partout.
    session.execute(update(Book).where(Book.author_id == local.id)
                    .values(author=local.full_name))
    return f"appliqué (version {local.version})"


class ReferentielConsumer(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True, name="kafka-referentiel")

    def run(self):
        while True:
            try:
                consumer = KafkaConsumer(
                    REFERENTIEL_TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    group_id=f"univ-{UNIVERSITY_CODE.lower()}-referentiel",
                    auto_offset_reset="earliest",  # première fois : tout relire depuis le début
                    enable_auto_commit=False,      # on valide l'offset nous-mêmes, APRÈS la base
                    value_deserializer=lambda v: json.loads(v),
                )
                log.info("réplication des auteurs : à l'écoute de %s", REFERENTIEL_TOPIC)
                for record in consumer:
                    envelope = record.value
                    with SessionLocal() as session:
                        result = apply_author_event(session, envelope)
                        session.commit()
                    consumer.commit()
                    log.info("%s %s : %s", envelope["type"],
                             envelope["payload"]["full_name"], result)
            except Exception as exc:
                log.warning("réplication en attente (%s), nouvel essai dans 3 s", exc)
                time.sleep(3)