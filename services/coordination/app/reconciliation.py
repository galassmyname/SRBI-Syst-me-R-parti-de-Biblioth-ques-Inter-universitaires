"""Réconciliation : retrouver un état sûr quand on ne sait pas ce qui s'est passé.

Une réservation est « douteuse » si elle reste PENDING trop longtemps. Pour
chacune, on demande une PREUVE à l'université propriétaire, puis on applique
UNE seule transition autorisée :

| Preuve locale                         | Décision                               |
|---------------------------------------|----------------------------------------|
| prêt actif trouvé                     | COMMITTED (quota conservé)             |
| prêt trouvé mais déjà rendu           | RETURNED (quota libéré une fois)       |
| aucune trace, délai de grâce écoulé   | ABORTED (quota libéré une fois)        |
| aucune trace, délai de grâce en cours | on attend (quota conservé)             |
| université injoignable                | on attend (quota conservé)             |
| identifiant de prêt contradictoire    | CONFLIT : rien ne change, alerte admin |
"""

from datetime import timedelta

import httpx
from sqlalchemy import or_, select

from . import saga
from .config import UNIVERSITY_URLS
from .messaging import utcnow
from .models import ReconciliationRecord, Reservation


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
            return (
                "CONFLICT",
                f"Prêt local {proof['loan_id']} différent de {reservation.local_loan_id}",
            )
        if proof["status"] == "ACTIVE":
            saga.commit(session, reservation, proof["loan_id"])
            return "COMMITTED", "Prêt local actif retrouvé"
        reservation.local_loan_id = proof["loan_id"]
        saga.mark_returned(session, reservation)
        return "RETURNED", "Prêt local déjà rendu"

    age = utcnow() - reservation.created_at
    if age >= timedelta(seconds=grace_seconds):
        saga.abort(session, reservation, "Aucune trace locale après le délai de grâce")
        return "ABORTED", "Aucune trace locale, quota libéré"
    return "DEFERRED_GRACE", "Aucune trace locale, délai de grâce en cours"


def reconcile(
    session, timeout_seconds: int = 60, grace_seconds: int = 900
) -> list[dict]:
    limit = utcnow() - timedelta(seconds=timeout_seconds)
    candidates = session.scalars(
        select(Reservation)
        .where(
            or_(
                (Reservation.status == "PENDING") & (Reservation.created_at < limit),
                Reservation.status == "REQUIRES_RECONCILIATION",
            )
        )
        .with_for_update(skip_locked=True)
    ).all()

    report = []
    for reservation in candidates:
        if reservation.status == "PENDING":
            reservation.status = "REQUIRES_RECONCILIATION"
            saga.event(session, reservation, "ReconciliationRequested")
        outcome, detail = decide(session, reservation, grace_seconds)
        session.add(
            ReconciliationRecord(
                reservation_id=reservation.id, outcome=outcome, detail=detail
            )
        )
        saga.event(
            session,
            reservation,
            (
                "ReconciliationDeferred"
                if outcome.startswith("DEFERRED") or outcome == "CONFLICT"
                else "ReconciliationCompleted"
            ),
            outcome=outcome,
        )
        report.append(
            {
                "reservation_id": reservation.id,
                "outcome": outcome,
                "status": reservation.status,
                "detail": detail,
            }
        )
    session.commit()
    return report
