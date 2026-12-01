"""Tables de la base de coordination.

Le service central ne stocke AUCUNE donnée personnelle : seulement
l'identifiant pseudonyme de l'étudiant, ses réservations et son quota.
"""
from datetime import datetime
from uuid import uuid4

from sqlalchemy import DateTime, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from .db import Base
from .messaging import utcnow


def new_id() -> str:
    return str(uuid4())


class Reservation(Base):
    """Une demande d'emprunt, suivie comme une saga (étape 13 : états du cahier §5.7).

    status (état métier de la réservation, vu par l'étudiant) :
        PENDING -> COMMITTED -> RETURNED
        PENDING -> ABORTED
        PENDING -> UNKNOWN (délai dépassé, résultat incertain, quota conservé)
                -> COMMITTED / RETURNED / ABORTED après réconciliation

    saga_state (où en est l'orchestration) :
        STARTED          réservation créée, commande écrite dans l'outbox
        LOCAL_PENDING    commande publiée sur RabbitMQ, on attend l'université
        COMPLETED        l'université a confirmé (prêt créé, puis éventuellement rendu)
        ABORTED          échec confirmé, quota libéré
        REQUIRES_RECONCILIATION  résultat incertain : il faut une preuve
    """
    __tablename__ = "reservations"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    global_student_id: Mapped[str] = mapped_column(String(64), index=True)
    university_code: Mapped[str] = mapped_column(String(10))  # bibliothèque propriétaire
    copy_id: Mapped[str] = mapped_column(String(36))
    status: Mapped[str] = mapped_column(String(30), default="PENDING")
    saga_state: Mapped[str] = mapped_column(String(30), default="STARTED")
    local_loan_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    # Étape 15 : recopiés depuis la confirmation de l'université, pour l'affichage.
    book_title: Mapped[str | None] = mapped_column(String(255), nullable=True)
    copy_code: Mapped[str | None] = mapped_column(String(50), nullable=True)
    due_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow,
                                                 onupdate=utcnow)


class StudentQuota(Base):
    """Compteur global : nombre d'emprunts actifs (ou en cours de création)."""
    __tablename__ = "student_quotas"

    global_student_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    active_loans: Mapped[int] = mapped_column(Integer, default=0)


class ReconciliationRecord(Base):
    """Trace de chaque décision de réconciliation."""
    __tablename__ = "reconciliation_records"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    reservation_id: Mapped[str] = mapped_column(String(36), index=True)
    outcome: Mapped[str] = mapped_column(String(40))
    detail: Mapped[str] = mapped_column(Text, default="")
    reconciled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)