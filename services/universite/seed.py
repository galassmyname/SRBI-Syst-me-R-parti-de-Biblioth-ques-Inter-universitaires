"""Remplit le réseau avec des données de démonstration.

1. Crée les auteurs dans le RÉFÉRENTIEL CENTRAL (via la coordination).
2. Attend qu'ils soient répliqués par Kafka dans les trois universités.
3. Crée les ouvrages et leurs exemplaires dans chaque université.

Prérequis : les 3 services université ET la coordination tournent.
Si la coordination est lancée avec --auth, le script se connecte à Keycloak
avec le compte admin-srbi.
Utilisation : python seed.py
"""
import json
import time
import urllib.error
import urllib.parse
import urllib.request

COORDINATION = "http://localhost:8000/api/v1"
KEYCLOAK_TOKEN = "http://localhost:8080/realms/srbi/protocol/openid-connect/token"

AUTHORS = [
    # (nom, nationalité, année de naissance)
    ("Cheikh Hamidou Kane", "Sénégalaise", 1928),
    ("Andrew Tanenbaum", "Américaine", 1944),
    ("Cheikh Anta Diop", "Sénégalaise", 1923),
    ("Martin Kleppmann", "", None),
    ("Mariama Bâ", "Sénégalaise", 1929),
    ("Gwen Shapira", "", None),
]

BOOKS = {
    8001: [  # UGB
        ("978-2-07-036024-5", "L'Aventure ambiguë", "Cheikh Hamidou Kane", 3),
        ("978-2-266-12345-1", "Systèmes répartis", "Andrew Tanenbaum", 3),
    ],
    8002: [  # UCAD
        ("978-2-7071-1234-2", "Nations nègres et culture", "Cheikh Anta Diop", 3),
        ("978-1-4920-4313-7", "Designing Data-Intensive Applications", "Martin Kleppmann", 3),
    ],
    8003: [  # UADB
        ("978-2-7087-0350-6", "Une si longue lettre", "Mariama Bâ", 3),
        ("978-1-4919-3611-9", "Kafka: The Definitive Guide", "Gwen Shapira", 3),
    ],
}


def request(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        if e.code == 409:
            return None  # déjà présent : on ignore
        raise


def admin_headers():
    """Jeton Keycloak d'admin-srbi si Keycloak répond, sinon rien (mode sans --auth)."""
    form = urllib.parse.urlencode({"grant_type": "password", "client_id": "srbi-frontend",
                                   "username": "admin-srbi", "password": "srbi123"}).encode()
    try:
        with urllib.request.urlopen(KEYCLOAK_TOKEN, data=form, timeout=5) as r:
            return {"Authorization": f"Bearer {json.loads(r.read())['access_token']}"}
    except Exception:
        return {}


# 1. Auteurs dans le référentiel central
headers = admin_headers()
for name, nationality, year in AUTHORS:
    created = request("POST", f"{COORDINATION}/referentiel/authors",
                      {"full_name": name, "nationality": nationality, "birth_year": year}, headers)
    print(f"[référentiel] {'ajouté' if created else 'déjà présent'} : {name}")
author_ids = {a["full_name"]: a["id"]
              for a in request("GET", f"{COORDINATION}/referentiel/authors", headers=headers)}

# 2. Attendre la réplication Kafka dans chaque université
for port in BOOKS:
    for _ in range(30):
        local = {a["id"] for a in request("GET", f"http://localhost:{port}/api/v1/authors")}
        if set(author_ids.values()) <= local:
            print(f"[{port}] auteurs répliqués ({len(local)})")
            break
        time.sleep(1)
    else:
        raise SystemExit(f"[{port}] les auteurs ne sont pas arrivés : Kafka et le service tournent-ils ?")

# 3. Ouvrages et exemplaires
for port, books in BOOKS.items():
    for isbn, title, author, nb_copies in books:
        book = request("POST", f"http://localhost:{port}/api/v1/books",
                       {"isbn": isbn, "title": title, "author_id": author_ids[author]})
        if book is None:
            print(f"[{port}] déjà présent : {title}")
            continue
        for i in range(1, nb_copies + 1):
            request("POST", f"http://localhost:{port}/api/v1/books/{book['id']}/copies",
                    {"copy_code": f"{isbn}-EX{i}"})
        print(f"[{port}] ajouté : {title} ({nb_copies} exemplaire(s))")