"""Étape 10 : gestion du catalogue par le bibliothécaire.
 
Le catalogue appartient à chaque université : la coordination ne stocke
aucun livre. Elle joue ici le rôle de PASSERELLE sécurisée :
  1. elle vérifie le jeton Keycloak et le rôle LIBRARIAN ;
  2. elle lit l'université du bibliothécaire dans le jeton (groupe Keycloak) ;
  3. elle transmet la demande au service de CETTE université, et d'aucune autre.
 
L'URL ne contient jamais de code d'université : un bibliothécaire de l'UGB
ne peut donc pas modifier le catalogue de l'UCAD, même en bricolant la requête.
"""
import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.orm import Session
 
from .auth import User, require
from .config import UNIVERSITY_URLS
from .db import get_session
from .models import Reservation
 
router = APIRouter(prefix="/api/v1/librarian", tags=["Catalogue (bibliothécaire)"])
 
 
class BookIn(BaseModel):
    isbn: str
    title: str
    author_id: str  # étape 11 : un auteur du référentiel central
    description: str = ""
 
 
class BookPatch(BaseModel):
    isbn: str | None = None
    title: str | None = None
    author_id: str | None = None
    description: str | None = None
 
 
class CopyIn(BaseModel):
    copy_code: str
 
 
class CopyStatusIn(BaseModel):
    status: str
 
 
def forward(user: User, method: str, path: str, body: dict | None = None,
            params: dict | None = None):
    """Transmet la requête au service de l'université du bibliothécaire."""
    if user.university not in UNIVERSITY_URLS:
        raise HTTPException(403, "Aucune université associée à ce compte")
    url = f"{UNIVERSITY_URLS[user.university]}/api/v1{path}"
    try:
        response = httpx.request(method, url, json=body, params=params, timeout=5)
    except httpx.HTTPError:
        raise HTTPException(503, f"Service {user.university} indisponible")
    data = response.json() if response.content else None
    if response.status_code >= 400:
        detail = data.get("detail") if isinstance(data, dict) else None
        raise HTTPException(response.status_code, detail or "Erreur du service université")
    return data
 
 
@router.get("/books")
def my_catalog(q: str | None = None, user: User = Depends(require("LIBRARIAN"))):
    return forward(user, "GET", "/books", params={"q": q} if q else None)
 
 
@router.post("/books", status_code=201)
def create_book(data: BookIn, user: User = Depends(require("LIBRARIAN"))):
    return forward(user, "POST", "/books", data.model_dump())
 
 
@router.put("/books/{book_id}")
def update_book(book_id: str, data: BookPatch, user: User = Depends(require("LIBRARIAN"))):
    return forward(user, "PUT", f"/books/{book_id}", data.model_dump(exclude_none=True))
 
 
@router.post("/books/{book_id}/copies", status_code=201)
def add_copy(book_id: str, data: CopyIn, user: User = Depends(require("LIBRARIAN"))):
    return forward(user, "POST", f"/books/{book_id}/copies", data.model_dump())
 
 
@router.patch("/copies/{copy_id}")
def change_copy_status(copy_id: str, data: CopyStatusIn,
                       user: User = Depends(require("LIBRARIAN"))):
    return forward(user, "PATCH", f"/copies/{copy_id}", data.model_dump())
 
 
# ---------- Étape 15 : tableau de bord du bibliothécaire ----------
@router.get("/stats")
def my_stats(user: User = Depends(require("LIBRARIAN")), session: Session = Depends(get_session)):
    """Indicateurs locaux : ceux de la base de l'université + ceux de la coordination."""
    local = forward(user, "GET", "/internal/stats")
    in_progress = session.scalar(select(func.count()).select_from(Reservation)
                                 .where(Reservation.university_code == user.university,
                                        Reservation.status.in_(["PENDING", "UNKNOWN"])))
    return {**local, "requests_in_progress": in_progress}
 
 
@router.get("/activity")
def my_activity(user: User = Depends(require("LIBRARIAN")), session: Session = Depends(get_session)):
    """Les 15 dernières opérations de la bibliothèque (emprunts, retours, refus)."""
    rows = session.scalars(select(Reservation)
                           .where(Reservation.university_code == user.university)
                           .order_by(Reservation.updated_at.desc()).limit(15))
    return [{"id": r.id, "status": r.status, "book_title": r.book_title,
             "copy_code": r.copy_code, "reason": r.reason, "updated_at": r.updated_at}
            for r in rows]
 