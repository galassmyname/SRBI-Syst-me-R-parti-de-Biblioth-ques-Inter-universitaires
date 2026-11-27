"""Les tables de la base locale d'une université.

Book  : un ouvrage (titre, ISBN...)
Copy  : un exemplaire physique d'un ouvrage (un livre peut en avoir plusieurs)
Loan  : un prêt d'un exemplaire à un étudiant
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import ForeignKey, String, DateTime
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .db import Base


def new_id() -> str:
    return str(uuid4())


def now() -> datetime:
    return datetime.now(timezone.utc)


class Book(Base):
    __tablename__ = "books"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    isbn: Mapped[str] = mapped_column(String(20), unique=True)
    title: Mapped[str] = mapped_column(String(255))
    author: Mapped[str] = mapped_column(String(255))

    copies: Mapped[list["Copy"]] = relationship(back_populates="book")


class Copy(Base):
    __tablename__ = "copies"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    book_id: Mapped[str] = mapped_column(ForeignKey("books.id"))
    copy_code: Mapped[str] = mapped_column(String(50), unique=True)
    # AVAILABLE (disponible) ou BORROWED (emprunté)
    status: Mapped[str] = mapped_column(String(20), default="AVAILABLE")

    book: Mapped[Book] = relationship(back_populates="copies")


class Loan(Base):
    __tablename__ = "loans"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    copy_id: Mapped[str] = mapped_column(ForeignKey("copies.id"))
    # Identifiant pseudonyme de l'étudiant : on ne stocke pas son nom ici.
    # Réservation du service de coordination qui a demandé ce prêt.
    # unique=True : une même réservation ne peut jamais créer deux prêts.
    reservation_id: Mapped[str] = mapped_column(String(36), unique=True)
    global_student_id: Mapped[str] = mapped_column(String(64))
    # ACTIVE (en cours) ou RETURNED (rendu)
    status: Mapped[str] = mapped_column(String(20), default="ACTIVE")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    due_date: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: now() + timedelta(days=14)
    )
    returned_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
