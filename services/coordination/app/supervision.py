"""Étape 12 : supervision du réseau pour l'administrateur central.
 
Une seule route, GET /api/v1/admin/network, qui rassemble :
  - l'état de chaque service (répond ? en combien de temps ?) ;
  - les indicateurs agrégés des universités (livres, exemplaires, prêts) ;
  - RabbitMQ : chaque file, ses messages en attente, ses consommateurs, la DLQ ;
  - Kafka : les topics et le RETARD (lag) de chaque groupe de consommateurs ;
  - les outbox : messages écrits mais pas encore publiés ;
  - les réservations à surveiller (douteuses, à réconcilier).
 
Le cahier des charges demande de ne pas exposer de données personnelles :
on ne renvoie ici que des compteurs.
"""
import time
from datetime import timedelta
 
import httpx
from fastapi import APIRouter, Depends
from kafka import KafkaAdminClient, KafkaConsumer
from sqlalchemy import func, select
from sqlalchemy.orm import Session
 
from .auth import User, require
from .config import KAFKA_BOOTSTRAP, RABBITMQ_API, RABBITMQ_API_AUTH, UNIVERSITY_URLS
from .db import get_session
from .messaging import OutboxEvent, utcnow
from .models import Reservation
from .referentiel import RefSession
 
router = APIRouter(prefix="/api/v1/admin", tags=["Supervision"])
 
 
def check_universities() -> list[dict]:
    result = []
    for code, url in UNIVERSITY_URLS.items():
        start = time.perf_counter()
        try:
            stats = httpx.get(f"{url}/api/v1/internal/stats", timeout=2).json()
            result.append({"name": code, "up": True,
                           "latency_ms": round((time.perf_counter() - start) * 1000), **stats})
        except httpx.HTTPError:
            result.append({"name": code, "up": False})
    return result
 
 
def check_rabbitmq() -> dict:
    try:
        queues = httpx.get(f"{RABBITMQ_API}/queues", auth=RABBITMQ_API_AUTH, timeout=2).json()
    except httpx.HTTPError as exc:
        return {"up": False, "error": str(exc)}
    return {"up": True, "queues": [
        {"name": q["name"],
         "ready": q.get("messages_ready", 0),             # en attente d'un consommateur
         "unacked": q.get("messages_unacknowledged", 0),  # en cours de traitement
         "consumers": q.get("consumers", 0)}
        for q in sorted(queues, key=lambda q: q["name"])
    ]}
 
 
def check_kafka() -> dict:
    """Retard (lag) = dernier offset du topic - offset validé par le groupe."""
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, request_timeout_ms=3000)
        consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, request_timeout_ms=3000)
    except Exception as exc:
        return {"up": False, "error": str(exc)}
    try:
        topics = [t for t in admin.list_topics() if not t.startswith("__")]
        groups = []
        for group_id, _protocol in admin.list_consumer_groups():
            offsets = admin.list_consumer_group_offsets(group_id)
            if not offsets:
                continue
            ends = consumer.end_offsets(list(offsets))
            lag = sum(max(0, ends[tp] - meta.offset) for tp, meta in offsets.items())
            groups.append({"group": group_id,
                           "topics": sorted({tp.topic for tp in offsets}),
                           "lag": lag})
        return {"up": True, "topics": sorted(topics),
                "groups": sorted(groups, key=lambda g: g["group"])}
    except Exception as exc:
        return {"up": False, "error": str(exc)}
    finally:
        admin.close()
        consumer.close()
 
 
def outbox_stats(session: Session) -> dict:
    pending = session.scalar(select(func.count()).select_from(OutboxEvent)
                             .where(OutboxEvent.published_at.is_(None)))
    oldest = session.scalar(select(func.min(OutboxEvent.created_at))
                            .where(OutboxEvent.published_at.is_(None)))
    return {"pending": pending, "oldest_pending": oldest}
 
 
@router.get("/network")
def network(user: User = Depends(require("SRBI_ADMIN")), session: Session = Depends(get_session)):
    universities = check_universities()
    up = [u for u in universities if u["up"]]
    with RefSession() as ref_session:
        referentiel_outbox = outbox_stats(ref_session)
    doubtful_limit = utcnow() - timedelta(seconds=60)
    return {
        "services": [{"name": "COORDINATION", "up": True}] + universities,
        "totals": {
            "universities_up": len(up),
            "universities_total": len(universities),
            "books": sum(u["books"] for u in up),
            "copies": sum(u["copies"] for u in up),
            "active_loans": sum(u["active_loans"] for u in up),
        },
        "rabbitmq": check_rabbitmq(),
        "kafka": check_kafka(),
        "outbox": {
            "coordination": outbox_stats(session),
            "referentiel": referentiel_outbox,
            **{u["name"]: {"pending": u["outbox_pending"],
                           "oldest_pending": u["outbox_oldest_pending"]} for u in up},
        },
        "attention": {
            "pending_too_long": session.scalar(
                select(func.count()).select_from(Reservation)
                .where(Reservation.status == "PENDING", Reservation.created_at < doubtful_limit)),
            "requires_reconciliation": session.scalar(
                select(func.count()).select_from(Reservation)
                .where(Reservation.status == "UNKNOWN")),
        },
    }
 
 
 