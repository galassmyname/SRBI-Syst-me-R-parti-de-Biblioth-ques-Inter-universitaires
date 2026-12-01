"""Service université : l'API d'UNE bibliothèque (UGB, UCAD ou UADB).

Depuis l'étape 4, les prêts et les retours n'arrivent plus par HTTP mais par
RabbitMQ, envoyés par le service de coordination (qui contrôle le quota).
Au démarrage, on lance deux fils d'exécution :
- le consommateur de la file de l'université (univ.xxx.commands)
- le relais Outbox, qui publie nos réponses et nos événements
"""
import logging
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from .config import UNIVERSITY_CODE, UNIVERSITY_NAME
from .db import Base, engine, get_session
from .handlers import handle_command, loan_details
from .messaging import (EVENTS_TOPIC, OutboxEvent, OutboxRelay, ProcessedEvent, RabbitConsumer,
                        add_to_outbox, university_queue)
from .models import Author, Book, Copy, Loan
from .replication import ReferentielConsumer
from .schemas import (AuthorOut, BookCreate, BookOut, BookUpdate, CopyCreate, CopyOut,
                      CopyStatusUpdate, LoanOut)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
Base.metadata.create_all(engine)


@asynccontextmanager
async def lifespan(app: FastAPI):
    RabbitConsumer(university_queue(UNIVERSITY_CODE), handle_command).start()
    OutboxRelay().start()
    ReferentielConsumer().start()  # étape 11 : copie locale des auteurs (Kafka)
    yield


app = FastAPI(title=f"SRBI - Service {UNIVERSITY_CODE}", version="3.0", lifespan=lifespan)


def to_book_out(book: Book) -> BookOut:
    out = BookOut.model_validate(book)
    out.university_code = UNIVERSITY_CODE
    return out


@app.get("/health")
def health():
    return {"status": "ok", "university": UNIVERSITY_CODE, "name": UNIVERSITY_NAME}


# ---------- Catalogue (géré par le bibliothécaire de l'université) ----------
# Ces routes ne sont pas appelées directement par le navigateur : elles passent
# par la coordination, qui vérifie le jeton Keycloak et l'université du
# bibliothécaire (étape 10). Chaque modification publie un événement Kafka,
# écrit dans l'outbox DANS LA MÊME TRANSACTION que la modification.

def publish_catalog_event(session: Session, event_type: str, book: Book, **extra):
    add_to_outbox(session, destination="kafka", target=EVENTS_TOPIC,
                  routing_key=book.id,  # clé Kafka : tous les événements d'un livre dans l'ordre
                  message_type=event_type,
                  payload={"book_id": book.id, "isbn": book.isbn, "title": book.title,
                           "university_code": UNIVERSITY_CODE, **extra},
                  correlation_id=str(uuid4()))


def get_book_or_404(session: Session, book_id: str) -> Book:
    book = session.scalar(select(Book).options(selectinload(Book.copies))
                          .where(Book.id == book_id))
    if book is None:
        raise HTTPException(404, "Ouvrage introuvable")
    return book


def get_local_author(session: Session, author_id: str) -> Author:
    author = session.get(Author, author_id)
    if author is None:
        # L'auteur existe peut-être au référentiel mais n'est pas encore arrivé par Kafka.
        raise HTTPException(422, "Auteur inconnu ici (réplication en cours ? réessayez)")
    return author


@app.post("/api/v1/books", response_model=BookOut, status_code=201)
def create_book(data: BookCreate, session: Session = Depends(get_session)):
    if session.scalar(select(Book).where(Book.isbn == data.isbn)):
        raise HTTPException(409, "Un ouvrage avec cet ISBN existe déjà")
    author = get_local_author(session, data.author_id)
    book = Book(**data.model_dump(), author=author.full_name)
    session.add(book)
    session.flush()
    publish_catalog_event(session, "BookCreated", book, author_id=author.id, author=author.full_name)
    session.commit()
    return to_book_out(get_book_or_404(session, book.id))


@app.get("/api/v1/books", response_model=list[BookOut])
def list_books(q: str | None = None, session: Session = Depends(get_session)):
    query = select(Book).options(selectinload(Book.copies)).order_by(Book.title)
    if q:
        pattern = f"%{q}%"
        query = query.where(Book.title.ilike(pattern) | Book.author.ilike(pattern)
                            | Book.isbn.ilike(pattern))
    return [to_book_out(b) for b in session.scalars(query)]


@app.get("/api/v1/books/{book_id}", response_model=BookOut)
def get_book(book_id: str, session: Session = Depends(get_session)):
    return to_book_out(get_book_or_404(session, book_id))


@app.put("/api/v1/books/{book_id}", response_model=BookOut)
def update_book(book_id: str, data: BookUpdate, session: Session = Depends(get_session)):
    book = get_book_or_404(session, book_id)
    changes = data.model_dump(exclude_none=True)
    if "isbn" in changes and changes["isbn"] != book.isbn and \
            session.scalar(select(Book).where(Book.isbn == changes["isbn"])):
        raise HTTPException(409, "Un ouvrage avec cet ISBN existe déjà")
    if "author_id" in changes:
        book.author = get_local_author(session, changes["author_id"]).full_name
    for field, value in changes.items():
        setattr(book, field, value)
    publish_catalog_event(session, "BookUpdated", book, changed_fields=sorted(changes))
    session.commit()
    return to_book_out(get_book_or_404(session, book_id))


@app.post("/api/v1/books/{book_id}/copies", response_model=CopyOut, status_code=201)
def add_copy(book_id: str, data: CopyCreate, session: Session = Depends(get_session)):
    book = get_book_or_404(session, book_id)
    if session.scalar(select(Copy).where(Copy.copy_code == data.copy_code)):
        raise HTTPException(409, "Ce code d'exemplaire existe déjà")
    copy = Copy(book_id=book_id, copy_code=data.copy_code)
    session.add(copy)
    session.flush()
    publish_catalog_event(session, "CopyAdded", book, copy_id=copy.id, copy_code=copy.copy_code)
    session.commit()
    session.refresh(copy)
    return copy


@app.patch("/api/v1/copies/{copy_id}", response_model=CopyOut)
def change_copy_status(copy_id: str, data: CopyStatusUpdate,
                       session: Session = Depends(get_session)):
    # Verrou : un prêt (RabbitMQ) ne peut pas prendre l'exemplaire pendant qu'on le modifie.
    copy = session.scalar(select(Copy).where(Copy.id == copy_id).with_for_update())
    if copy is None:
        raise HTTPException(404, "Exemplaire introuvable")
    if copy.status == "BORROWED":
        raise HTTPException(409, "Exemplaire emprunté : il faut d'abord enregistrer le retour")
    if copy.status != data.status:
        old = copy.status
        copy.status = data.status
        publish_catalog_event(session, "CopyStatusChanged", copy.book, copy_id=copy.id,
                              copy_code=copy.copy_code, old_status=old, new_status=data.status)
    session.commit()
    session.refresh(copy)
    return copy


# ---------- Auteurs : copie locale du référentiel (lecture seule) ----------

@app.get("/api/v1/authors", response_model=list[AuthorOut])
def list_local_authors(session: Session = Depends(get_session)):
    """Ce que CETTE université a reçu du référentiel. Utile pour voir la réplication."""
    return list(session.scalars(select(Author).order_by(Author.full_name)))


# ---------- Supervision (étape 12) ----------

@app.get("/api/v1/internal/stats")
def internal_stats(session: Session = Depends(get_session)):
    """Indicateurs AGRÉGÉS pour l'administrateur central : aucune donnée personnelle."""
    copies = dict(session.execute(select(Copy.status, func.count()).group_by(Copy.status)).all())
    oldest = session.scalar(select(func.min(OutboxEvent.created_at))
                            .where(OutboxEvent.published_at.is_(None)))
    return {
        "university_code": UNIVERSITY_CODE,
        "books": session.scalar(select(func.count()).select_from(Book)),
        "copies": sum(copies.values()),
        "copies_by_status": copies,
        "active_loans": session.scalar(select(func.count()).select_from(Loan)
                                       .where(Loan.status == "ACTIVE")),
        "overdue_loans": session.scalar(select(func.count()).select_from(Loan)
                                        .where(Loan.status == "ACTIVE",
                                               Loan.due_date < func.now())),
        "returns_total": session.scalar(select(func.count()).select_from(Loan)
                                        .where(Loan.status == "RETURNED")),
        "authors_replicated": session.scalar(select(func.count()).select_from(Author)),
        "outbox_pending": session.scalar(select(func.count()).select_from(OutboxEvent)
                                         .where(OutboxEvent.published_at.is_(None))),
        "outbox_oldest_pending": oldest,
        "messages_processed": session.scalar(select(func.count()).select_from(ProcessedEvent)),
    }


# ---------- Prêts (lecture seule : ils arrivent par RabbitMQ) ----------

@app.get("/api/v1/loans", response_model=list[LoanOut])
def list_loans(student: str | None = None, session: Session = Depends(get_session)):
    query = select(Loan).order_by(Loan.created_at.desc())
    if student:
        query = query.where(Loan.global_student_id == student)
    return list(session.scalars(query))


@app.get("/api/v1/internal/reservations/{reservation_id}/proof")
def loan_proof(reservation_id: str, session: Session = Depends(get_session)):
    """Preuve d'état local, demandée par la réconciliation (étape 7)."""
    loan = session.scalar(select(Loan).where(Loan.reservation_id == reservation_id))
    if loan is None:
        return {"found": False, "university_code": UNIVERSITY_CODE}
    return {"found": True, "status": loan.status, "university_code": UNIVERSITY_CODE,
            **loan_details(session, loan)}