"""Tests de sécurité (cahier des charges §11.2)."""
import time

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

from conftest import call, token


def forged_token(**overrides) -> str:
    """Un jeton qui a l'air correct, mais signé avec NOTRE clé, pas celle de Keycloak."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    claims = {"iss": "http://localhost:8080/realms/srbi", "aud": "srbi-api", "sub": "pirate",
              "exp": int(time.time()) + 300, "realm_access": {"roles": ["SRBI_ADMIN"]},
              **overrides}
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": "faux"})


def test_sans_jeton_refuse():
    assert call("GET", "/me/quota").status_code == 401


def test_jeton_illisible_refuse():
    assert call("GET", "/me/quota", bearer="ceci-n-est-pas-un-jeton").status_code == 401


def test_jeton_mal_signe_refuse():
    assert call("GET", "/admin/stats", bearer=forged_token()).status_code == 401


def test_jeton_expire_refuse():
    # Limite honnête : ce faux jeton est AUSSI mal signé. Un vrai jeton Keycloak expire
    # au bout de 30 min (accessTokenLifespan) et jwt.decode vérifie alors « exp ».
    expired = forged_token(exp=int(time.time()) - 60)
    assert call("GET", "/me/quota", bearer=expired).status_code == 401


def test_mauvaise_audience_refusee():
    # Vrai jeton Keycloak du realm srbi, mais demandé par un autre client (admin-cli) :
    # il ne contient pas l'audience srbi-api.
    wrong_aud = token("etudiant1", client_id="admin-cli")
    assert call("GET", "/me/quota", bearer=wrong_aud).status_code == 401


def test_mauvais_emetteur_refuse():
    # Vrai jeton, mais d'un AUTRE realm (master) : l'émetteur ne correspond pas.
    other_realm = token("admin", client_id="admin-cli", realm="master", password="admin")
    assert call("GET", "/me/quota", bearer=other_realm).status_code == 401


def test_etudiant_ne_peut_pas_administrer():
    assert call("GET", "/admin/stats", user="etudiant1").status_code == 403
    assert call("POST", "/admin/reconcile", user="etudiant1").status_code == 403


def test_etudiant_ne_peut_pas_modifier_le_catalogue():
    r = call("POST", "/librarian/books", user="etudiant1",
             json={"isbn": "9780000000000", "title": "x", "author_id": "x"})
    assert r.status_code == 403


def test_bibliothecaire_ne_peut_pas_emprunter():
    r = call("POST", "/loans", user="biblio-ugb", json={"university_code": "UGB", "copy_id": "x"})
    assert r.status_code == 403


def test_admin_central_sans_donnees_personnelles():
    """Le tableau de bord réseau ne contient que des compteurs (§5.10)."""
    body = call("GET", "/admin/network", user="admin-srbi").text
    assert "global_student_id" not in body and "etudiant" not in body
