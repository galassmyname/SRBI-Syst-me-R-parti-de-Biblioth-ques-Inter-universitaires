"""Formes des données échangées en JSON (entrées et sorties de l'API).
 
Pydantic vérifie automatiquement les données reçues : si un champ manque,
FastAPI répond 422 sans qu'on écrive une ligne de contrôle.
"""
from datetime import datetime
from typing import Literal
 
from pydantic import BaseModel, ConfigDict, Field
 
 
class BookCreate(BaseModel):
    isbn: str = Field(min_length=10, max_length=20)
    title: str = Field(min_length=1, max_length=255)
    author_id: str  # étape 11 : l'auteur vient du référentiel central
    description: str = ""
 
 
class BookUpdate(BaseModel):
    """Modification d'un ouvrage : on n'envoie que les champs à changer."""
    isbn: str | None = Field(default=None, min_length=10, max_length=20)
    title: str | None = Field(default=None, min_length=1, max_length=255)
    author_id: str | None = None
    description: str | None = None
 
 
class CopyCreate(BaseModel):
    copy_code: str = Field(min_length=1, max_length=50)
 
 
class CopyStatusUpdate(BaseModel):
    # BORROWED n'est pas dans la liste : seul un prêt (via RabbitMQ) peut emprunter un exemplaire.
    status: Literal["AVAILABLE", "MAINTENANCE", "LOST"]
 
 
class CopyOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    copy_code: str
    status: str
 
 
class BookOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    isbn: str
    title: str
    author_id: str | None = None
    author: str
    description: str = ""
    university_code: str = ""
    copies: list[CopyOut] = []
 
 
class LoanOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    copy_id: str
    reservation_id: str
    global_student_id: str
    status: str
    due_date: datetime
    returned_at: datetime | None
 
 
class AuthorOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    full_name: str
    nationality: str
    birth_year: int | None
    version: int
    replicated_at: datetime
 