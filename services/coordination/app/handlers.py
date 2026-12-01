"""Réponses des universités, reçues par RabbitMQ dans la file coordination.replies."""
import logging
 
from sqlalchemy import select
 
from . import saga
from .models import Reservation
 
log = logging.getLogger("handlers")
 
 
def get_reservation(session, envelope) -> Reservation | None:
    reservation_id = envelope["payload"]["reservation_id"]
    return session.scalar(select(Reservation).where(Reservation.id == reservation_id)
                          .with_for_update())
 
 
def handle_reply(session, envelope):
    reservation = get_reservation(session, envelope)
    if reservation is None:
        log.warning("réponse pour une réservation inconnue : %s", envelope["payload"])
        return
    data = envelope["payload"]
    kind = envelope["type"]
    if kind == "loan.created":
        saga.commit(session, reservation, data["loan_id"], details=data)
    elif kind == "loan.rejected":
        saga.abort(session, reservation, data["reason"])
    elif kind == "loan.returned":
        saga.mark_returned(session, reservation)
    elif kind == "loan.return_rejected":
        log.warning("retour refusé par %s : %s", data["university_code"], data["reason"])
    else:
        raise ValueError(f"Réponse inconnue : {kind}")  # -> DLQ
 