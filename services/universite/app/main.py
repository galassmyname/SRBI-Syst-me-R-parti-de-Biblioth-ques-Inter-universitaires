"""Service université : l'API d'UNE bibliothèque (UGB, UCAD ou UADB).

Les prêts et les retours n'arrivent plus par HTTP mais par RabbitMQ, envoyés
par le service de coordination (qui contrôle le quota). Au démarrage, on lance :
- le consommateur de la file de l'université (univ.xxx.commands)
- le relais Outbox, qui publie nos réponses et nos événements
"""

import logging
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from .config import UNIVERSITY_CODE, UNIVERSITY_NAME
from .db import Base, engine, get_session
from .handlers import handle_command
from .messaging import OutboxRelay, RabbitConsumer, university_queue
from .models import Book, Copy, Loan
from .schemas import BookCreate, BookOut, CopyCreate, CopyOut, LoanOut

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
Base.metadata.create_all(engine)


@asynccontextmanager
async def lifespan(app: FastAPI):
    RabbitConsumer(university_queue(UNIVERSITY_CODE), handle_command).start()
    OutboxRelay().start()
    yield


app = FastAPI(
    title=f"SRBI - Service {UNIVERSITY_CODE}", version="2.0", lifespan=lifespan
)


def to_book_out(book: Book) -> BookOut:
    out = BookOut.model_validate(book)
    out.university_code = UNIVERSITY_CODE
    return out


@app.get("/health")
def health():
    return {"status": "ok", "university": UNIVERSITY_CODE, "name": UNIVERSITY_NAME}


# ---------- Catalogue (géré par le bibliothécaire de l'université) ----------


@app.post("/api/v1/books", response_model=BookOut, status_code=201)
def create_book(data: BookCreate, session: Session = Depends(get_session)):
    if session.scalar(select(Book).where(Book.isbn == data.isbn)):
        raise HTTPException(409, "Un ouvrage avec cet ISBN existe déjà")
    book = Book(**data.model_dump())
    session.add(book)
    session.commit()
    session.refresh(book)
    return to_book_out(book)


@app.get("/api/v1/books", response_model=list[BookOut])
def list_books(q: str | None = None, session: Session = Depends(get_session)):
    query = select(Book).options(selectinload(Book.copies)).order_by(Book.title)
    if q:
        pattern = f"%{q}%"
        query = query.where(Book.title.ilike(pattern) | Book.author.ilike(pattern))
    return [to_book_out(b) for b in session.scalars(query)]


@app.post("/api/v1/books/{book_id}/copies", response_model=CopyOut, status_code=201)
def add_copy(book_id: str, data: CopyCreate, session: Session = Depends(get_session)):
    if not session.get(Book, book_id):
        raise HTTPException(404, "Ouvrage introuvable")
    copy = Copy(book_id=book_id, copy_code=data.copy_code)
    session.add(copy)
    session.commit()
    session.refresh(copy)
    return copy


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
    return {
        "found": True,
        "loan_id": loan.id,
        "status": loan.status,
        "university_code": UNIVERSITY_CODE,
    }
