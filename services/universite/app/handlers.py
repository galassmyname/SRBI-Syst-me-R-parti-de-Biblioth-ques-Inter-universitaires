"""Ce que fait l'université quand elle reçoit une commande par RabbitMQ.
 
Deux commandes possibles, envoyées par le service de coordination :
- loan.create : crée un prêt pour une réservation
- loan.return : enregistre le retour d'un prêt
 
Chaque réponse part par l'outbox : vers RabbitMQ (réponse à la coordination)
et vers Kafka (événement métier pour l'historique).
"""
from sqlalchemy import select
 
from .config import UNIVERSITY_CODE
from .messaging import EVENTS_TOPIC, REPLIES_EXCHANGE, add_to_outbox
from .models import Copy, Loan, now
 
 
def reply(session, envelope, message_type, payload):
    """Répond à la coordination via RabbitMQ."""
    add_to_outbox(session, destination="rabbitmq", target=REPLIES_EXCHANGE,
                  routing_key="coordination", message_type=message_type,
                  payload={**payload, "university_code": UNIVERSITY_CODE},
                  correlation_id=envelope["correlation_id"])
 
 
def publish_event(session, envelope, event_type, payload):
    """Publie un événement métier dans Kafka."""
    add_to_outbox(session, destination="kafka", target=EVENTS_TOPIC,
                  routing_key=payload["global_student_id"], message_type=event_type,
                  payload={**payload, "university_code": UNIVERSITY_CODE},
                  correlation_id=envelope["correlation_id"])
 
 
def loan_details(session, loan: Loan) -> dict:
    """Infos utiles à l'étudiant, renvoyées avec la confirmation (étape 15)."""
    copy = session.get(Copy, loan.copy_id)
    return {"loan_id": loan.id, "book_title": copy.book.title, "copy_code": copy.copy_code,
            "due_date": loan.due_date.isoformat()}
 
 
def handle_loan_create(session, envelope):
    data = envelope["payload"]
 
    # Idempotence métier : si un prêt existe déjà pour cette réservation,
    # on renvoie simplement la même réponse, sans créer un second prêt.
    existing = session.scalar(select(Loan).where(Loan.reservation_id == data["reservation_id"]))
    if existing:
        reply(session, envelope, "loan.created",
              {"reservation_id": existing.reservation_id, **loan_details(session, existing)})
        return
 
    copy = session.scalar(select(Copy).where(Copy.id == data["copy_id"]).with_for_update())
    if copy is None or copy.status != "AVAILABLE":
        if copy is None:
            reason = "Exemplaire introuvable"
        elif copy.status == "BORROWED":
            reason = "Exemplaire déjà emprunté"
        else:  # MAINTENANCE ou LOST (étape 10)
            reason = f"Exemplaire indisponible ({copy.status})"
        reply(session, envelope, "loan.rejected",
              {"reservation_id": data["reservation_id"], "reason": reason})
        return
 
    copy.status = "BORROWED"
    loan = Loan(copy_id=copy.id, reservation_id=data["reservation_id"],
                global_student_id=data["global_student_id"])
    session.add(loan)
    session.flush()  # donne un id au prêt avant le commit
    reply(session, envelope, "loan.created",
          {"reservation_id": loan.reservation_id, **loan_details(session, loan)})
    publish_event(session, envelope, "LoanCreated",
                  {"loan_id": loan.id, "reservation_id": loan.reservation_id,
                   "copy_id": copy.id, "global_student_id": loan.global_student_id})
 
 
def handle_loan_return(session, envelope):
    data = envelope["payload"]
    loan = session.scalar(
        select(Loan).where(Loan.reservation_id == data["reservation_id"]).with_for_update()
    )
    if loan is None:
        reply(session, envelope, "loan.return_rejected",
              {"reservation_id": data["reservation_id"], "reason": "Prêt inconnu ici"})
        return
 
    if loan.status == "ACTIVE":
        loan.status = "RETURNED"
        loan.returned_at = now()
        session.get(Copy, loan.copy_id).status = "AVAILABLE"
        publish_event(session, envelope, "LoanReturned",
                      {"loan_id": loan.id, "reservation_id": loan.reservation_id,
                       "global_student_id": loan.global_student_id})
    # Déjà rendu ? On confirme encore, sans rien modifier (idempotence).
    reply(session, envelope, "loan.returned",
          {"reservation_id": loan.reservation_id, "loan_id": loan.id})
 
 
HANDLERS = {
    "loan.create": handle_loan_create,
    "loan.return": handle_loan_return,
}
 
 
def handle_command(session, envelope):
    handler = HANDLERS.get(envelope["type"])
    if handler is None:
        raise ValueError(f"Commande inconnue : {envelope['type']}")  # -> DLQ
    handler(session, envelope)
 