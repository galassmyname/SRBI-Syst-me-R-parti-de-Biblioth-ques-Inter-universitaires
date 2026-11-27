"""Formes des données échangées en JSON (entrées et sorties de l'API).

Pydantic vérifie automatiquement les données reçues : si un champ manque,
FastAPI répond 422 sans qu'on écrive une ligne de contrôle.
"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict


class BookCreate(BaseModel):
    isbn: str
    title: str
    author: str


class CopyCreate(BaseModel):
    copy_code: str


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
    author: str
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
