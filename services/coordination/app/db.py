"""Connexion à la base PostgreSQL de coordination."""

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from .config import DATABASE_URL

# pool_pre_ping : vérifie la connexion avant usage (utile après un redémarrage de PostgreSQL)
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine)


class Base(DeclarativeBase):
    """Classe mère de tous nos modèles (tables)."""


def get_session():
    """Donne une session par requête HTTP, et la ferme à la fin.

    FastAPI appelle cette fonction grâce à Depends(get_session).
    """
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()
