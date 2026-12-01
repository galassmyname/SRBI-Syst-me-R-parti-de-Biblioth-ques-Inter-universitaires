"""Les transitions d'état d'une réservation et le quota.
 
TOUTE modification d'état passe par ici. Chaque fonction vérifie l'état de
départ : une transition interdite ne fait rien. C'est ce qui garantit qu'un
quota n'est jamais libéré deux fois, même si un message arrive en double.
"""
import json
import logging
from datetime import datetime
 
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
 
from .config import MAX_QUOTA
from .messaging import COMMANDS_EXCHANGE, EVENTS_TOPIC, add_to_outbox
from .models import ReconciliationRecord, Reservation, StudentQuota
 
log = logging.getLogger("saga")
 
# Une réservation encore « ouverte » peut recevoir un résultat (confirmation ou rejet).
# UNKNOWN en fait partie : une réponse tardive reste acceptée (étape 13).
OPEN_STATES = {"PENDING", "UNKNOWN"}
 
 
class QuotaExceeded(Exception):
    pass
 
 
def lock_quota(session, student_id: str) -> StudentQuota:
    """Récupère le compteur de l'étudiant en le VERROUILLANT jusqu'au commit.
 
    Deux demandes simultanées du même étudiant passent donc l'une après
    l'autre : impossible de dépasser 5 en cliquant très vite.
    """
    session.execute(insert(StudentQuota).values(global_student_id=student_id, active_loans=0)
                    .on_conflict_do_nothing())
    return session.scalar(select(StudentQuota)
                          .where(StudentQuota.global_student_id == student_id)
                          .with_for_update())
 
 
def event(session, reservation: Reservation, event_type: str, **extra):
    add_to_outbox(session, destination="kafka", target=EVENTS_TOPIC,
                  routing_key=reservation.global_student_id, message_type=event_type,
                  payload={"reservation_id": reservation.id,
                           "global_student_id": reservation.global_student_id,
                           "university_code": reservation.university_code,
                           "status": reservation.status,
                           "saga_state": reservation.saga_state, **extra},
                  correlation_id=reservation.id)
 
 
def command(session, reservation: Reservation, command_type: str, payload: dict):
    add_to_outbox(session, destination="rabbitmq", target=COMMANDS_EXCHANGE,
                  routing_key=reservation.university_code, message_type=command_type,
                  payload=payload, correlation_id=reservation.id)
 
 
def start_loan(session, student_id: str, university_code: str, copy_id: str) -> Reservation:
    """Étape 1 de la saga : contrôle du quota, réservation et commande."""
    quota = lock_quota(session, student_id)
    if quota.active_loans >= MAX_QUOTA:
        raise QuotaExceeded()
    quota.active_loans += 1  # on RÉSERVE la place tout de suite
 
    reservation = Reservation(global_student_id=student_id, university_code=university_code,
                              copy_id=copy_id, status="PENDING", saga_state="STARTED")
    session.add(reservation)
    session.flush()
    command(session, reservation, "loan.create",
            {"reservation_id": reservation.id, "copy_id": copy_id,
             "global_student_id": student_id})
    event(session, reservation, "LoanReservationCreated")
    event(session, reservation, "QuotaReserved", active_loans=quota.active_loans)
    return reservation
 
 
def release_quota(session, reservation: Reservation):
    quota = lock_quota(session, reservation.global_student_id)
    quota.active_loans = max(0, quota.active_loans - 1)
    event(session, reservation, "QuotaReleased", active_loans=quota.active_loans)
 
 
def on_command_published(session, outbox_event):
    """Appelé par le relais outbox : la commande loan.create est partie sur RabbitMQ.
 
    STARTED -> LOCAL_PENDING. On sait maintenant que la demande est chez le
    broker : c'est à l'université de jouer.
    """
    if outbox_event.message_type != "loan.create":
        return
    reservation_id = json.loads(outbox_event.body)["payload"]["reservation_id"]
    reservation = session.get(Reservation, reservation_id)
    if reservation and reservation.saga_state == "STARTED":
        reservation.saga_state = "LOCAL_PENDING"
 
 
def commit(session, reservation: Reservation, loan_id: str, details: dict | None = None):
    if reservation.status == "ABORTED":
        # Preuve contradictoire : l'université a créé un prêt pour une réservation
        # déjà annulée (et dont le quota a été libéré). On ne change rien
        # automatiquement : on le signale à l'administrateur.
        log.warning("réponse tardive contradictoire pour %s", reservation.id)
        session.add(ReconciliationRecord(
            reservation_id=reservation.id, outcome="CONFLICT",
            detail=f"Prêt local {loan_id} créé pour une réservation déjà ABORTED"))
        event(session, reservation, "ReservationConflictDetected", loan_id=loan_id)
        return
    if reservation.status not in OPEN_STATES:
        log.info("commit ignoré : réservation %s déjà %s", reservation.id, reservation.status)
        return
    reservation.status = "COMMITTED"
    reservation.saga_state = "COMPLETED"
    reservation.reason = None  # efface un éventuel « pas de réponse » laissé par UNKNOWN
    reservation.local_loan_id = loan_id
    details = details or {}
    reservation.book_title = details.get("book_title")
    reservation.copy_code = details.get("copy_code")
    if details.get("due_date"):
        reservation.due_date = datetime.fromisoformat(details["due_date"])
    event(session, reservation, "LoanReservationCommitted", loan_id=loan_id)
 
 
def abort(session, reservation: Reservation, reason: str):
    if reservation.status not in OPEN_STATES:
        log.info("abort ignoré : réservation %s déjà %s", reservation.id, reservation.status)
        return
    reservation.status = "ABORTED"
    reservation.saga_state = "ABORTED"
    reservation.reason = reason
    release_quota(session, reservation)  # le quota n'est libéré qu'ICI, une seule fois
    event(session, reservation, "LoanReservationAborted", reason=reason)
 
 
def mark_unknown(session, reservation: Reservation, reason: str):
    """Délai dépassé sans réponse : on ne sait pas. On NE libère PAS le quota."""
    if reservation.status != "PENDING":
        return
    reservation.status = "UNKNOWN"
    reservation.saga_state = "REQUIRES_RECONCILIATION"
    reservation.reason = reason
    event(session, reservation, "LoanReservationUnknown", reason=reason)
 
 
def mark_returned(session, reservation: Reservation):
    if reservation.status not in {"COMMITTED", "UNKNOWN"}:
        log.info("retour ignoré : réservation %s déjà %s", reservation.id, reservation.status)
        return
    reservation.status = "RETURNED"
    reservation.saga_state = "COMPLETED"
    release_quota(session, reservation)  # libéré une seule fois : RETURNED n'est plus modifiable
    event(session, reservation, "LoanReservationReturned")
 