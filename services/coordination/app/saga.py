"""Les transitions d'état d'une réservation et le quota.

TOUTE modification d'état passe par ici. Chaque fonction vérifie l'état de
départ : une transition interdite ne fait rien. C'est ce qui garantit qu'un
quota n'est jamais libéré deux fois, même si un message arrive en double.
"""

import logging

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from .config import MAX_QUOTA
from .messaging import COMMANDS_EXCHANGE, EVENTS_TOPIC, add_to_outbox
from .models import Reservation, StudentQuota

log = logging.getLogger("saga")

OPEN_STATES = {"PENDING", "REQUIRES_RECONCILIATION"}


class QuotaExceeded(Exception):
    pass


def lock_quota(session, student_id: str) -> StudentQuota:
    """Récupère le compteur de l'étudiant en le VERROUILLANT jusqu'au commit.

    Deux demandes simultanées du même étudiant passent donc l'une après
    l'autre : impossible de dépasser 5 en cliquant très vite.
    """
    session.execute(
        insert(StudentQuota)
        .values(global_student_id=student_id, active_loans=0)
        .on_conflict_do_nothing()
    )
    return session.scalar(
        select(StudentQuota)
        .where(StudentQuota.global_student_id == student_id)
        .with_for_update()
    )


def event(session, reservation: Reservation, event_type: str, **extra):
    add_to_outbox(
        session,
        destination="kafka",
        target=EVENTS_TOPIC,
        routing_key=reservation.global_student_id,
        message_type=event_type,
        payload={
            "reservation_id": reservation.id,
            "global_student_id": reservation.global_student_id,
            "university_code": reservation.university_code,
            "status": reservation.status,
            **extra,
        },
        correlation_id=reservation.id,
    )


def command(session, reservation: Reservation, command_type: str, payload: dict):
    add_to_outbox(
        session,
        destination="rabbitmq",
        target=COMMANDS_EXCHANGE,
        routing_key=reservation.university_code,
        message_type=command_type,
        payload=payload,
        correlation_id=reservation.id,
    )


def start_loan(
    session, student_id: str, university_code: str, copy_id: str
) -> Reservation:
    """Étape 1 de la saga : contrôle du quota, réservation et commande."""
    quota = lock_quota(session, student_id)
    if quota.active_loans >= MAX_QUOTA:
        raise QuotaExceeded()
    quota.active_loans += 1  # on RÉSERVE la place tout de suite

    reservation = Reservation(
        global_student_id=student_id, university_code=university_code, copy_id=copy_id
    )
    session.add(reservation)
    session.flush()
    command(
        session,
        reservation,
        "loan.create",
        {
            "reservation_id": reservation.id,
            "copy_id": copy_id,
            "global_student_id": student_id,
        },
    )
    event(session, reservation, "LoanReservationCreated")
    event(session, reservation, "QuotaReserved", active_loans=quota.active_loans)
    return reservation


def release_quota(session, reservation: Reservation):
    quota = lock_quota(session, reservation.global_student_id)
    quota.active_loans = max(0, quota.active_loans - 1)
    event(session, reservation, "QuotaReleased", active_loans=quota.active_loans)


def commit(session, reservation: Reservation, loan_id: str):
    if reservation.status not in OPEN_STATES:
        log.info(
            "commit ignoré : réservation %s déjà %s", reservation.id, reservation.status
        )
        return
    reservation.status = "COMMITTED"
    reservation.local_loan_id = loan_id
    event(session, reservation, "LoanReservationCommitted", loan_id=loan_id)


def abort(session, reservation: Reservation, reason: str):
    if reservation.status not in OPEN_STATES:
        log.info(
            "abort ignoré : réservation %s déjà %s", reservation.id, reservation.status
        )
        return
    reservation.status = "ABORTED"
    reservation.reason = reason
    release_quota(session, reservation)  # le quota n'est libéré qu'ICI, une seule fois
    event(session, reservation, "LoanReservationAborted", reason=reason)


def mark_returned(session, reservation: Reservation):
    if reservation.status not in {"COMMITTED", "REQUIRES_RECONCILIATION"}:
        log.info(
            "retour ignoré : réservation %s déjà %s", reservation.id, reservation.status
        )
        return
    reservation.status = "RETURNED"
    release_quota(session, reservation)
    event(session, reservation, "LoanReservationReturned")
