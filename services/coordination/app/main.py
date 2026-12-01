"""Service de coordination : le cœur du SRBI.

Il ne possède aucun livre. Il applique les règles COMMUNES au réseau :
quota global de 5, réservations (saga), retour à la bibliothèque
propriétaire et réconciliation. Il parle aux universités par RabbitMQ et
publie ses événements dans Kafka, toujours via l'outbox.
"""
import logging
from contextlib import asynccontextmanager
from datetime import datetime

import httpx
from fastapi import Depends, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from . import catalog, referentiel, saga, supervision
from .auth import User, require
from .config import CONSUMER_ENABLED, MAX_QUOTA, UNIVERSITY_URLS
from .db import Base, engine, get_session
from .handlers import handle_reply
from .messaging import REPLIES_QUEUE, OutboxRelay, RabbitConsumer
from .models import ReconciliationRecord, Reservation, StudentQuota
from .reconciliation import ReconciliationLoop, reconcile

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
Base.metadata.create_all(engine)
referentiel.init_referentiel()  # étape 11 : tables de la base srbi_referentiel


@asynccontextmanager
async def lifespan(app: FastAPI):
    if CONSUMER_ENABLED:
        RabbitConsumer(REPLIES_QUEUE, handle_reply).start()
    else:
        logging.warning("Consommateur DÉSACTIVÉ : les réponses restent dans la file")
    OutboxRelay(on_published=saga.on_command_published).start()  # étape 13 : LOCAL_PENDING
    ReconciliationLoop(every=30).start()  # étape 13 : réconciliation automatique
    referentiel.start_referentiel_relay()  # étape 11 : publie les auteurs dans Kafka
    yield


app = FastAPI(title="SRBI - Coordination", version="1.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:3000"],
                   allow_methods=["*"], allow_headers=["*"])
app.include_router(catalog.router)  # étape 10 : catalogue du bibliothécaire
app.include_router(referentiel.router)  # étape 11 : référentiel des auteurs
app.include_router(supervision.router)  # étape 12 : supervision du réseau


# ---------- Formats JSON ----------
class LoanRequest(BaseModel):
    university_code: str
    copy_id: str


class ReservationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    global_student_id: str
    university_code: str
    copy_id: str
    status: str
    saga_state: str
    local_loan_id: str | None
    book_title: str | None
    copy_code: str | None
    due_date: datetime | None
    reason: str | None
    created_at: datetime
    updated_at: datetime


def find_reservation(session: Session, reservation_id: str) -> Reservation:
    reservation = session.scalar(select(Reservation).where(Reservation.id == reservation_id)
                                 .with_for_update())
    if reservation is None:
        raise HTTPException(404, "Réservation introuvable")
    return reservation


@app.get("/health")
def health():
    return {"status": "ok", "service": "coordination"}


# ---------- Recherche fédérée (appels HTTP synchrones) ----------
@app.get("/api/v1/catalog")
def federated_search(q: str | None = None):
    """Interroge les 3 universités. Une université en panne n'empêche pas la recherche."""
    results, unavailable = [], []
    for code, url in UNIVERSITY_URLS.items():
        try:
            response = httpx.get(f"{url}/api/v1/books", params={"q": q} if q else None, timeout=2)
            response.raise_for_status()
            results.extend(response.json())
        except httpx.HTTPError:
            unavailable.append(code)
    return {"results": results, "unavailable": unavailable}


# ---------- Étudiant ----------
@app.post("/api/v1/loans", response_model=ReservationOut, status_code=202)
def request_loan(data: LoanRequest, user: User = Depends(require("STUDENT")),
                 session: Session = Depends(get_session)):
    """Demande d'emprunt. Répond 202 : la demande est acceptée, pas encore confirmée."""
    code = data.university_code.upper()
    if code not in UNIVERSITY_URLS:
        raise HTTPException(400, "Université inconnue")
    try:
        reservation = saga.start_loan(session, user.id, code, data.copy_id)
    except saga.QuotaExceeded:
        session.rollback()
        raise HTTPException(409, f"Quota global atteint ({MAX_QUOTA} emprunts actifs)")
    session.commit()
    session.refresh(reservation)
    return reservation


@app.get("/api/v1/me/loans", response_model=list[ReservationOut])
def my_loans(user: User = Depends(require("STUDENT")), session: Session = Depends(get_session)):
    return list(session.scalars(select(Reservation)
                                .where(Reservation.global_student_id == user.id)
                                .order_by(Reservation.created_at.desc())))


@app.get("/api/v1/me/quota")
def my_quota(user: User = Depends(require("STUDENT")), session: Session = Depends(get_session)):
    quota = session.get(StudentQuota, user.id)
    used = quota.active_loans if quota else 0
    return {"global_student_id": user.id, "active_loans": used, "max": MAX_QUOTA,
            "remaining": MAX_QUOTA - used}


@app.get("/api/v1/reservations/{reservation_id}", response_model=ReservationOut)
def get_reservation(reservation_id: str, user: User = Depends(require("STUDENT", "LIBRARIAN", "SRBI_ADMIN")),
                    session: Session = Depends(get_session)):
    reservation = session.get(Reservation, reservation_id)
    if reservation is None:
        raise HTTPException(404, "Réservation introuvable")
    if "SRBI_ADMIN" not in user.roles and "LIBRARIAN" not in user.roles \
            and reservation.global_student_id != user.id:
        raise HTTPException(403, "Ce n'est pas votre réservation")
    return reservation


# ---------- Bibliothécaire ----------
@app.get("/api/v1/librarian/loans", response_model=list[ReservationOut])
def librarian_loans(user: User = Depends(require("LIBRARIAN")),
                    session: Session = Depends(get_session)):
    """Emprunts en cours dans la bibliothèque du bibliothécaire."""
    return list(session.scalars(select(Reservation)
                                .where(Reservation.university_code == user.university,
                                       Reservation.status == "COMMITTED")
                                .order_by(Reservation.created_at.desc())))


@app.post("/api/v1/librarian/returns/{reservation_id}", response_model=ReservationOut,
          status_code=202)
def register_return(reservation_id: str, user: User = Depends(require("LIBRARIAN")),
                    session: Session = Depends(get_session)):
    reservation = find_reservation(session, reservation_id)
    # Règle métier : on rend le livre à la bibliothèque qui l'a prêté.
    if reservation.university_code != user.university:
        raise HTTPException(409, f"Retour refusé : ce livre appartient à {reservation.university_code}")
    if reservation.status == "RETURNED":
        return reservation  # déjà rendu : rien à faire (idempotence)
    if reservation.status != "COMMITTED":
        raise HTTPException(409, f"Impossible de rendre une réservation {reservation.status}")
    saga.command(session, reservation, "loan.return", {"reservation_id": reservation.id})
    session.commit()
    session.refresh(reservation)
    return reservation


# ---------- Administrateur central ----------
@app.get("/api/v1/admin/reservations", response_model=list[ReservationOut])
def admin_reservations(status: str | None = None, user: User = Depends(require("SRBI_ADMIN")),
                       session: Session = Depends(get_session)):
    query = select(Reservation).order_by(Reservation.created_at.desc()).limit(200)
    if status:
        query = query.where(Reservation.status == status.upper())
    return list(session.scalars(query))


@app.get("/api/v1/admin/stats")
def admin_stats(user: User = Depends(require("SRBI_ADMIN")), session: Session = Depends(get_session)):
    by_status = dict(session.execute(select(Reservation.status, func.count())
                                     .group_by(Reservation.status)).all())
    by_university = dict(session.execute(select(Reservation.university_code, func.count())
                                         .where(Reservation.status == "COMMITTED")
                                         .group_by(Reservation.university_code)).all())
    return {"reservations_by_status": by_status, "active_loans_by_university": by_university}


@app.get("/api/v1/admin/reconciliations")
def admin_reconciliations(user: User = Depends(require("SRBI_ADMIN")),
                          session: Session = Depends(get_session)):
    records = session.scalars(select(ReconciliationRecord)
                              .order_by(ReconciliationRecord.reconciled_at.desc()).limit(50))
    return [{"reservation_id": r.reservation_id, "outcome": r.outcome, "detail": r.detail,
             "reconciled_at": r.reconciled_at} for r in records]


@app.post("/api/v1/admin/reconcile")
def run_reconciliation(timeout_seconds: int = 60, grace_seconds: int = 900,
                       user: User = Depends(require("SRBI_ADMIN")),
                       session: Session = Depends(get_session)):
    """Lance la réconciliation. Valeurs par défaut : douteuse après 60 s, grâce de 15 min."""
    return {"report": reconcile(session, timeout_seconds, grace_seconds)}