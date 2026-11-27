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
    """Une demande d'emprunt, suivie comme une saga.

    États : PENDING -> COMMITTED -> RETURNED
            PENDING -> ABORTED
            PENDING -> REQUIRES_RECONCILIATION -> COMMITTED / RETURNED / ABORTED
    """

    __tablename__ = "reservations"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    global_student_id: Mapped[str] = mapped_column(String(64), index=True)
    university_code: Mapped[str] = mapped_column(
        String(10)
    )  # bibliothèque propriétaire
    copy_id: Mapped[str] = mapped_column(String(36))
    status: Mapped[str] = mapped_column(String(30), default="PENDING")
    local_loan_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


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
    reconciled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )
