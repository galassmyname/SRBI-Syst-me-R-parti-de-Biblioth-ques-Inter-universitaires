"""Tests du catalogue, des auteurs et de la réplication Kafka (étapes 10 et 11)."""
import time
import uuid

import httpx

from conftest import UNIVERSITIES, call


def unique_isbn() -> str:
    return "979" + str(uuid.uuid4().int)[:10]


def wait_replicated(author_id: str, version: int, timeout: float = 15):
    """Attend que les 3 universités aient la bonne version de l'auteur."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        versions = {}
        for code, url in UNIVERSITIES.items():
            local = {a["id"]: a for a in httpx.get(f"{url}/api/v1/authors").json()}
            versions[code] = local.get(author_id, {}).get("version")
        if all(v == version for v in versions.values()):
            return
        time.sleep(0.5)
    raise AssertionError(f"réplication incomplète : {versions}")


def test_auteur_replique_dans_les_trois_universites():
    name = f"Auteur Test {uuid.uuid4().hex[:6]}"
    author = call("POST", "/referentiel/authors", user="biblio-ugb",
                  json={"full_name": name, "nationality": "Sénégalaise"}).json()
    assert author["version"] == 1
    wait_replicated(author["id"], 1)

    # Modification centrale -> version 2 partout
    call("PUT", f"/referentiel/authors/{author['id']}", user="admin-srbi",
         json={"full_name": name + " (modifié)"})
    wait_replicated(author["id"], 2)


def test_auteur_en_double_refuse():
    name = f"Doublon {uuid.uuid4().hex[:6]}"
    assert call("POST", "/referentiel/authors", user="biblio-ucad", json={"full_name": name}).status_code == 201
    assert call("POST", "/referentiel/authors", user="biblio-ucad", json={"full_name": name}).status_code == 409


def test_bibliothecaire_gere_son_catalogue():
    author = call("GET", "/referentiel/authors", user="biblio-uadb").json()[0]
    isbn = unique_isbn()
    book = call("POST", "/librarian/books", user="biblio-uadb",
                json={"isbn": isbn, "title": "Livre de test", "author_id": author["id"]})
    assert book.status_code == 201
    book = book.json()
    assert book["university_code"] == "UADB" and book["author"] == author["full_name"]

    # Doublon d'ISBN refusé
    again = call("POST", "/librarian/books", user="biblio-uadb",
                 json={"isbn": isbn, "title": "Autre", "author_id": author["id"]})
    assert again.status_code == 409

    # Modification, exemplaire, changement d'état
    r = call("PUT", f"/librarian/books/{book['id']}", user="biblio-uadb", json={"title": "Livre modifié"})
    assert r.json()["title"] == "Livre modifié"
    copy = call("POST", f"/librarian/books/{book['id']}/copies", user="biblio-uadb",
                json={"copy_code": f"T-{isbn}"}).json()
    r = call("PATCH", f"/librarian/copies/{copy['id']}", user="biblio-uadb", json={"status": "MAINTENANCE"})
    assert r.json()["status"] == "MAINTENANCE"

    # Le livre apparaît dans la recherche fédérée, avec son université d'origine
    results = call("GET", "/catalog", user="etudiant1", params={"q": "Livre modifié"}).json()["results"]
    assert any(b["id"] == book["id"] and b["university_code"] == "UADB" for b in results)


def test_bibliothecaire_ne_touche_pas_une_autre_universite():
    ucad_copy = httpx.get(f"{UNIVERSITIES['UCAD']}/api/v1/books").json()[0]["copies"][0]
    r = call("PATCH", f"/librarian/copies/{ucad_copy['id']}", user="biblio-ugb", json={"status": "LOST"})
    assert r.status_code == 404  # la passerelle ne cherche QUE dans l'UGB


def test_auteur_inconnu_refuse():
    r = call("POST", "/librarian/books", user="biblio-ugb",
             json={"isbn": unique_isbn(), "title": "x", "author_id": "inexistant"})
    assert r.status_code == 422
