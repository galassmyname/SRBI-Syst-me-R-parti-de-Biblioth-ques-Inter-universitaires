"""Outils communs aux tests automatisés du SRBI (étape 16).

Ce sont des tests d'INTÉGRATION : ils parlent aux vrais services, à Keycloak,
RabbitMQ et Kafka. Avant de lancer `pytest`, il faut donc que tout tourne :
  - docker compose up -d
  - les 3 universités (python run.py ugb / ucad / uadb)
  - la coordination AVEC Keycloak (python run.py --auth)
  - python seed.py déjà exécuté une fois
"""
import time

import httpx
import pytest

API = "http://localhost:8000/api/v1"
KEYCLOAK = "http://localhost:8080"
UNIVERSITIES = {"UGB": "http://localhost:8001", "UCAD": "http://localhost:8002",
                "UADB": "http://localhost:8003"}
LIBRARIAN_OF = {"UGB": "biblio-ugb", "UCAD": "biblio-ucad", "UADB": "biblio-uadb"}

_tokens: dict[tuple, str] = {}


def token(username: str, client_id: str = "srbi-frontend", realm: str = "srbi",
          password: str = "srbi123") -> str:
    """Demande un jeton à Keycloak (mis en cache pour la durée des tests)."""
    key = (username, client_id, realm)
    if key not in _tokens:
        r = httpx.post(f"{KEYCLOAK}/realms/{realm}/protocol/openid-connect/token",
                       data={"grant_type": "password", "client_id": client_id,
                             "username": username, "password": password})
        r.raise_for_status()
        _tokens[key] = r.json()["access_token"]
    return _tokens[key]


def call(method: str, path: str, user: str | None = None, bearer: str | None = None, **kw):
    headers = kw.pop("headers", {})
    if user:
        headers["Authorization"] = f"Bearer {token(user)}"
    elif bearer:
        headers["Authorization"] = f"Bearer {bearer}"
    return httpx.request(method, f"{API}{path}", headers=headers, timeout=10, **kw)


def wait_status(reservation_id: str, user: str, expected: set[str], timeout: float = 15):
    """Attend qu'une réservation atteigne un des états attendus (traitement asynchrone)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = call("GET", f"/reservations/{reservation_id}", user=user).json()
        if r["status"] in expected:
            return r
        time.sleep(0.5)
    raise AssertionError(f"réservation {reservation_id} restée {r['status']}, attendu {expected}")


def free_copies(code: str) -> list[dict]:
    """Exemplaires disponibles d'une université : [{'copy_id', 'title'}]."""
    books = httpx.get(f"{UNIVERSITIES[code]}/api/v1/books").json()
    return [{"copy_id": c["id"], "title": b["title"]}
            for b in books for c in b["copies"] if c["status"] == "AVAILABLE"]


def borrow(user: str, code: str, copy_id: str):
    return call("POST", "/loans", user=user, json={"university_code": code, "copy_id": copy_id})


def return_all(user: str):
    """Rend tous les emprunts actifs d'un étudiant (pour partir d'un état propre)."""
    for r in call("GET", "/me/loans", user=user).json():
        if r["status"] == "COMMITTED":
            call("POST", f"/librarian/returns/{r['id']}", user=LIBRARIAN_OF[r["university_code"]])
            wait_status(r["id"], user, {"RETURNED"})


@pytest.fixture(scope="session", autouse=True)
def services_running():
    """Vérifie que tout tourne avant de commencer, avec un message clair sinon."""
    for name, url in {"coordination": "http://localhost:8000", **UNIVERSITIES}.items():
        try:
            httpx.get(f"{url}/health", timeout=2).raise_for_status()
        except httpx.HTTPError:
            pytest.exit(f"Le service {name} ({url}) ne répond pas : lance-le avant les tests.")
    if call("GET", "/me/quota").status_code != 401:
        pytest.exit("La coordination doit être lancée avec --auth pour ces tests.")
