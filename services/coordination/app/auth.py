"""Qui fait la requête ? (authentification et rôles)

- AUTH_ENABLED=false (étapes 5 à 7) : on SIMULE l'utilisateur avec trois
  en-têtes HTTP, visibles dans /docs : X-Dev-User, X-Dev-Roles, X-Dev-University.
- AUTH_ENABLED=true (étape 8) : le frontend envoie un jeton JWT délivré par
  Keycloak. On vérifie sa signature, son émetteur (issuer), son audience et
  son expiration, puis on lit les rôles qu'il contient.
"""

from dataclasses import dataclass

import jwt
from fastapi import Depends, Header, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from .config import AUTH_ENABLED, KEYCLOAK_AUDIENCE, KEYCLOAK_ISSUER


@dataclass
class User:
    id: str  # identifiant pseudonyme (global_student_id)
    username: str
    roles: set[str]
    university: str | None  # université de rattachement (bibliothécaire)


bearer = HTTPBearer(auto_error=False)
_jwks_client = None


def jwks_client() -> jwt.PyJWKClient:
    """Télécharge (une fois) les clés publiques de Keycloak."""
    global _jwks_client
    if _jwks_client is None:
        _jwks_client = jwt.PyJWKClient(
            f"{KEYCLOAK_ISSUER}/protocol/openid-connect/certs"
        )
    return _jwks_client


def current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    x_dev_user: str = Header("stu-001", include_in_schema=not AUTH_ENABLED),
    x_dev_roles: str = Header(
        "STUDENT,LIBRARIAN,SRBI_ADMIN", include_in_schema=not AUTH_ENABLED
    ),
    x_dev_university: str = Header("UGB", include_in_schema=not AUTH_ENABLED),
) -> User:
    if not AUTH_ENABLED:
        roles = {r.strip().upper() for r in x_dev_roles.split(",") if r.strip()}
        return User(x_dev_user, x_dev_user, roles, x_dev_university.upper())

    if credentials is None:
        raise HTTPException(401, "Jeton manquant")
    token = credentials.credentials
    try:
        key = jwks_client().get_signing_key_from_jwt(token).key
        claims = jwt.decode(
            token,
            key,
            algorithms=["RS256"],
            audience=KEYCLOAK_AUDIENCE,
            issuer=KEYCLOAK_ISSUER,
        )
    except jwt.PyJWTError as exc:
        raise HTTPException(401, f"Jeton invalide : {exc}")
    roles = set(claims.get("realm_access", {}).get("roles", []))
    groups = claims.get(
        "groups", []
    )  # le groupe Keycloak = l'université (UGB, UCAD, UADB)
    university = groups[0].upper() if groups else None
    return User(claims["sub"], claims.get("preferred_username", ""), roles, university)


def require(*roles: str):
    """Dépendance FastAPI : refuse (403) si l'utilisateur n'a aucun des rôles."""

    def checker(user: User = Depends(current_user)) -> User:
        if not user.roles & set(roles):
            raise HTTPException(403, f"Rôle requis : {' ou '.join(roles)}")
        return user

    return checker
