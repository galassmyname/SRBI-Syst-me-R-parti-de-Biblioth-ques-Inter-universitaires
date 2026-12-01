"""Étape 11 : le référentiel central des auteurs.
 
Un auteur (Cheikh Anta Diop, Mariama Bâ...) est le même dans les trois
universités. Plutôt que chaque bibliothèque l'écrive à sa façon, on le
déclare UNE fois dans le référentiel central (base srbi_referentiel), puis
on le RÉPLIQUE vers les universités par Kafka :
 
  bibliothécaire -> POST /api/v1/referentiel/authors
     -> base srbi_referentiel : table authors + outbox (même transaction)
     -> relais outbox -> Kafka, topic srbi.referentiel (clé = id de l'auteur)
     -> chaque université lit le topic et met à jour SA copie locale
 
Pourquoi Kafka et pas RabbitMQ ? Ce n'est pas une commande pour UN service,
c'est un fait que TOUS doivent connaître, même une université ajoutée plus
tard : elle relira le topic depuis le début. Le topic est « compacté » :
Kafka garde au moins la dernière version de chaque auteur.
 
Chaque modification incrémente `version`. Une université n'applique un
événement que s'il est plus récent que sa copie : doublons et messages en
retard sont ignorés (idempotence par version).
 
Pour rester simple, ce module tourne dans le processus de la coordination,
mais avec SA base et SON relais outbox. En production, ce serait un service séparé.
"""
from datetime import datetime
from uuid import uuid4
 
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import DateTime, Integer, String, create_engine, func, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker
 
from .auth import User, require
from .config import REFERENTIEL_DATABASE_URL
from .messaging import OutboxEvent, OutboxRelay, add_to_outbox, utcnow
 
REFERENTIEL_TOPIC = "srbi.referentiel"
 
ref_engine = create_engine(REFERENTIEL_DATABASE_URL)
RefSession = sessionmaker(bind=ref_engine)
 
 
class RefBase(DeclarativeBase):
    pass
 
 
class Author(RefBase):
    __tablename__ = "authors"
 
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    full_name: Mapped[str] = mapped_column(String(255), unique=True)
    nationality: Mapped[str] = mapped_column(String(100), default="")
    birth_year: Mapped[int | None] = mapped_column(Integer, nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow,
                                                 onupdate=utcnow)
 
 
def init_referentiel():
    """Crée les tables du référentiel : authors + sa propre table outbox_events."""
    RefBase.metadata.create_all(ref_engine)
    OutboxEvent.__table__.create(ref_engine, checkfirst=True)
 
 
def start_referentiel_relay():
    OutboxRelay(session_factory=RefSession, name="outbox-relay-referentiel").start()
 
 
def get_ref_session():
    session = RefSession()
    try:
        yield session
    finally:
        session.close()
 
 
# ---------- Formats JSON ----------
class AuthorIn(BaseModel):
    full_name: str = Field(min_length=2, max_length=255)
    nationality: str = ""
    birth_year: int | None = Field(default=None, ge=0, le=2100)
 
 
class AuthorPatch(BaseModel):
    full_name: str | None = Field(default=None, min_length=2, max_length=255)
    nationality: str | None = None
    birth_year: int | None = Field(default=None, ge=0, le=2100)
 
 
class AuthorOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    full_name: str
    nationality: str
    birth_year: int | None
    version: int
 
 
def publish_author(session: Session, author: Author, event_type: str):
    """Écrit l'événement dans l'outbox du référentiel (même transaction que l'auteur)."""
    add_to_outbox(session, destination="kafka", target=REFERENTIEL_TOPIC,
                  routing_key=author.id,  # même clé = même partition = ordre garanti
                  message_type=event_type,
                  payload=AuthorOut.model_validate(author).model_dump(),
                  correlation_id=author.id)
 
 
# ---------- Routes ----------
router = APIRouter(prefix="/api/v1/referentiel", tags=["Référentiel des auteurs"])
 
 
@router.get("/authors", response_model=list[AuthorOut])
def list_authors(q: str | None = None,
                 user: User = Depends(require("STUDENT", "LIBRARIAN", "SRBI_ADMIN")),
                 session: Session = Depends(get_ref_session)):
    query = select(Author).order_by(Author.full_name)
    if q:
        query = query.where(Author.full_name.ilike(f"%{q}%"))
    return list(session.scalars(query))
 
 
@router.post("/authors", response_model=AuthorOut, status_code=201)
def create_author(data: AuthorIn, user: User = Depends(require("LIBRARIAN", "SRBI_ADMIN")),
                  session: Session = Depends(get_ref_session)):
    name = data.full_name.strip()
    if session.scalar(select(Author).where(func.lower(Author.full_name) == name.lower())):
        raise HTTPException(409, "Cet auteur existe déjà dans le référentiel")
    author = Author(full_name=name, nationality=data.nationality, birth_year=data.birth_year)
    session.add(author)
    session.flush()
    publish_author(session, author, "AuthorCreated")
    session.commit()
    session.refresh(author)
    return author
 
 
@router.put("/authors/{author_id}", response_model=AuthorOut)
def update_author(author_id: str, data: AuthorPatch,
                  user: User = Depends(require("LIBRARIAN", "SRBI_ADMIN")),
                  session: Session = Depends(get_ref_session)):
    author = session.scalar(select(Author).where(Author.id == author_id).with_for_update())
    if author is None:
        raise HTTPException(404, "Auteur introuvable")
    changes = data.model_dump(exclude_none=True)
    if not changes:
        return author
    for field, value in changes.items():
        setattr(author, field, value)
    author.version += 1  # chaque modification = une nouvelle version
    publish_author(session, author, "AuthorUpdated")
    session.commit()
    session.refresh(author)
    return author
 