"""Les tables de la base locale d'une université.

Author: COPIE locale d'un auteur du référentiel central (étape 11), reçue par Kafka
Book  : un ouvrage (titre, ISBN...)
Copy  : un exemplaire physique d'un ouvrage (un livre peut en avoir plusieurs)
Loan  : un prêt d'un exemplaire à un étudiant
"""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .db import Base


def new_id() -> str:
    return str(uuid4())


def now() -> datetime:
    return datetime.now(timezone.utc)


class Author(Base):
    """Réplique locale du référentiel central. On ne la modifie JAMAIS à la main :
    seul le consommateur Kafka (replication.py) l'écrit."""
    __tablename__ = "authors"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)  # même id que le référentiel
    full_name: Mapped[str] = mapped_column(String(255))
    nationality: Mapped[str] = mapped_column(String(100), default="")
    birth_year: Mapped[int | None] = mapped_column(Integer, nullable=True)
    version: Mapped[int] = mapped_column(Integer)  # version du référentiel
    replicated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now,
                                                    onupdate=now)


class Book(Base):
    __tablename__ = "books"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    isbn: Mapped[str] = mapped_column(String(20), unique=True)
    title: Mapped[str] = mapped_column(String(255))
    # author_id : lien vers l'auteur du référentiel (étape 11).
    # author    : son nom recopié, pour l'affichage et la recherche.
    author_id: Mapped[str | None] = mapped_column(ForeignKey("authors.id"), nullable=True)
    author: Mapped[str] = mapped_column(String(255))
    description: Mapped[str] = mapped_column(Text, default="")

    copies: Mapped[list["Copy"]] = relationship(back_populates="book", order_by="Copy.copy_code")


class Copy(Base):
    __tablename__ = "copies"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    book_id: Mapped[str] = mapped_column(ForeignKey("books.id"))
    copy_code: Mapped[str] = mapped_column(String(50), unique=True)
    # AVAILABLE (disponible), BORROWED (emprunté),
    # MAINTENANCE (en réparation) ou LOST (perdu) : seul AVAILABLE est empruntable.
    status: Mapped[str] = mapped_column(String(20), default="AVAILABLE")

    book: Mapped[Book] = relationship(back_populates="copies")


class Loan(Base):
    __tablename__ = "loans"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    copy_id: Mapped[str] = mapped_column(ForeignKey("copies.id"))
    # Réservation du service de coordination qui a demandé ce prêt.
    # unique=True : une même réservation ne peut jamais créer deux prêts.
    reservation_id: Mapped[str] = mapped_column(String(36), unique=True)
    # Identifiant pseudonyme de l'étudiant : on ne stocke pas son nom ici.
    global_student_id: Mapped[str] = mapped_column(String(64))
    # ACTIVE (en cours) ou RETURNED (rendu)
    status: Mapped[str] = mapped_column(String(20), default="ACTIVE")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    due_date: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: now() + timedelta(days=14)
    )
    returned_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)