"""Réconciliation : retrouver un état sûr quand on ne sait pas ce qui s'est passé.
 
Étape 13 : deux temps, comme dans le cahier des charges (§5.7 et 5.9).
 
1. DÉTECTION. Une réservation PENDING depuis plus de `timeout_seconds` passe
   en UNKNOWN (saga REQUIRES_RECONCILIATION). Le quota reste réservé : on ne
   sait pas si le prêt existe.
2. PREUVE. Pour chaque réservation UNKNOWN, on demande une preuve à
   l'université propriétaire, puis on applique UNE seule transition autorisée :
 
| Preuve locale                         | Décision                               |
|---------------------------------------|----------------------------------------|
| prêt actif trouvé                     | COMMITTED (quota conservé)             |
| prêt trouvé mais déjà rendu           | RETURNED (quota libéré une fois)       |
| aucune trace, délai de grâce écoulé   | ABORTED (quota libéré une fois)        |
| aucune trace, délai de grâce en cours | reste UNKNOWN (quota conservé)         |
| université injoignable                | reste UNKNOWN (quota conservé)         |
| identifiant de prêt contradictoire    | CONFLIT : rien ne change, alerte admin |
 
Un fil d'exécution (ReconciliationLoop) lance ce travail toutes les 30 s :
les réservations bloquées se règlent toutes seules. L'administrateur peut
aussi le lancer à la main depuis son tableau de bord.
"""
import logging
import threading
import time
from datetime import timedelta
 
import httpx
from sqlalchemy import select
 
from . import saga
from .config import UNIVERSITY_URLS
from .db import SessionLocal
from .messaging import utcnow
from .models import ReconciliationRecord, Reservation
 
log = logging.getLogger("reconciliation")
 
 
def ask_proof(reservation: Reservation) -> dict | None:
    """Demande la preuve à l'université. None si elle ne répond pas."""
    url = f"{UNIVERSITY_URLS[reservation.university_code]}/api/v1/internal/reservations/{reservation.id}/proof"
    try:
        response = httpx.get(url, timeout=3)
        response.raise_for_status()
        return response.json()
    except httpx.HTTPError:
        return None
 
 
def decide(session, reservation: Reservation, grace_seconds: int) -> tuple[str, str]:
    proof = ask_proof(reservation)
    if proof is None:
        return "DEFERRED_UNREACHABLE", "Université injoignable, quota conservé"
 
    if proof["found"]:
        if reservation.local_loan_id and reservation.local_loan_id != proof["loan_id"]:
            return "CONFLICT", f"Prêt local {proof['loan_id']} différent de {reservation.local_loan_id}"
        if proof["status"] == "ACTIVE":
            saga.commit(session, reservation, proof["loan_id"], details=proof)
            return "COMMITTED", "Prêt local actif retrouvé"
        reservation.local_loan_id = proof["loan_id"]
        saga.mark_returned(session, reservation)
        return "RETURNED", "Prêt local déjà rendu"
 
    age = utcnow() - reservation.created_at
    if age >= timedelta(seconds=grace_seconds):
        saga.abort(session, reservation, "Aucune trace locale après le délai de grâce")
        return "ABORTED", "Aucune trace locale, quota libéré"
    return "DEFERRED_GRACE", "Aucune trace locale, délai de grâce en cours"
 
 
def reconcile(session, timeout_seconds: int = 60, grace_seconds: int = 900) -> list[dict]:
    # 1. Détection : PENDING trop vieux -> UNKNOWN
    limit = utcnow() - timedelta(seconds=timeout_seconds)
    for reservation in session.scalars(
            select(Reservation)
            .where(Reservation.status == "PENDING", Reservation.created_at < limit)
            .with_for_update(skip_locked=True)):
        saga.mark_unknown(session, reservation, f"Pas de réponse après {timeout_seconds} s")
 
    # 2. Preuve : on traite toutes les réservations UNKNOWN
    candidates = session.scalars(
        select(Reservation).where(Reservation.status == "UNKNOWN")
        .with_for_update(skip_locked=True)
    ).all()
    report = []
    for reservation in candidates:
        outcome, detail = decide(session, reservation, grace_seconds)
        session.add(ReconciliationRecord(reservation_id=reservation.id,
                                         outcome=outcome, detail=detail))
        saga.event(session, reservation,
                   "ReconciliationDeferred" if outcome.startswith("DEFERRED") or outcome == "CONFLICT"
                   else "ReconciliationCompleted", outcome=outcome)
        report.append({"reservation_id": reservation.id, "outcome": outcome,
                       "status": reservation.status, "detail": detail})
    session.commit()
    return report
 
 
class ReconciliationLoop(threading.Thread):
    """Lance la réconciliation automatiquement, toutes les `every` secondes."""
 
    def __init__(self, every: int = 30):
        super().__init__(daemon=True, name="reconciliation")
        self.every = every
 
    def run(self):
        while True:
            time.sleep(self.every)
            try:
                with SessionLocal() as session:
                    report = reconcile(session)
                for line in report:
                    log.info("réconciliation %s : %s", line["reservation_id"][:8], line["outcome"])
            except Exception as exc:
                log.warning("réconciliation automatique impossible : %s", exc)
 