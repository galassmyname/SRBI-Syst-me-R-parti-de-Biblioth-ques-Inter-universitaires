"""Tests du quota global, point par point (cahier des charges §11.7)."""
import pytest

from conftest import LIBRARIAN_OF, borrow, call, free_copies, return_all, wait_status

STUDENT = "etudiant2"


@pytest.fixture(autouse=True)
def etat_propre():
    return_all(STUDENT)
    yield
    return_all(STUDENT)


def quota():
    return call("GET", "/me/quota", user=STUDENT).json()["active_loans"]


def test_quota_global_de_5_sur_tout_le_reseau():
    # Répartition sur les 3 universités : 2 UGB, 2 UCAD, 1 UADB (exemple du §5.5)
    plan = ["UGB", "UGB", "UCAD", "UCAD", "UADB"]
    reservations = []
    for n, code in enumerate(plan, start=1):
        copy = free_copies(code)[0]
        r = borrow(STUDENT, code, copy["copy_id"])
        assert r.status_code == 202, f"emprunt n°{n} refusé : {r.text}"   # points 1 à 3
        reservations.append(wait_status(r.json()["id"], STUDENT, {"COMMITTED"}))
    assert quota() == 5

    # Point 4 : le sixième emprunt est refusé, et rien n'est créé
    r = borrow(STUDENT, "UADB", free_copies("UADB")[0]["copy_id"])
    assert r.status_code == 409
    assert quota() == 5

    # Point 5 : un retour confirmé libère une place
    first = reservations[0]
    call("POST", f"/librarian/returns/{first['id']}", user=LIBRARIAN_OF[first["university_code"]])
    wait_status(first["id"], STUDENT, {"RETURNED"})
    assert quota() == 4

    # Point 7 : rejouer le même retour ne libère PAS une deuxième place
    r = call("POST", f"/librarian/returns/{first['id']}", user=LIBRARIAN_OF[first["university_code"]])
    assert r.status_code == 202 and r.json()["status"] == "RETURNED"
    assert quota() == 4

    # Point 6 : un nouvel emprunt redevient possible
    r = borrow(STUDENT, "UADB", free_copies("UADB")[0]["copy_id"])
    assert r.status_code == 202
    wait_status(r.json()["id"], STUDENT, {"COMMITTED"})
    assert quota() == 5


def test_retour_uniquement_a_la_bibliotheque_proprietaire():
    copy = free_copies("UCAD")[0]
    r = borrow(STUDENT, "UCAD", copy["copy_id"])
    reservation = wait_status(r.json()["id"], STUDENT, {"COMMITTED"})
    # La bibliothécaire de l'UGB essaie d'enregistrer le retour d'un livre de l'UCAD
    r = call("POST", f"/librarian/returns/{reservation['id']}", user="biblio-ugb")
    assert r.status_code == 409
    assert quota() == 1


def test_exemplaire_deja_emprunte_refuse():
    copy = free_copies("UGB")[0]
    first = borrow(STUDENT, "UGB", copy["copy_id"]).json()
    wait_status(first["id"], STUDENT, {"COMMITTED"})
    # Même exemplaire, demandé une seconde fois : l'université refuse, le quota est rendu.
    second = borrow(STUDENT, "UGB", copy["copy_id"]).json()
    result = wait_status(second["id"], STUDENT, {"ABORTED"})
    assert "emprunté" in result["reason"]
    assert quota() == 1
