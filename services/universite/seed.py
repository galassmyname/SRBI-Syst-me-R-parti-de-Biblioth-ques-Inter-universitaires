"""Remplit les trois bases avec des ouvrages de démonstration.

Les trois services doivent tourner (python run.py ugb / ucad / uadb).
Utilisation : python seed.py
"""

import json
import urllib.request

DATA = {
    8001: [  # UGB
        ("978-2-07-036024-5", "L'Aventure ambiguë", "Cheikh Hamidou Kane", 3),
        ("978-2-266-12345-1", "Systèmes répartis", "Andrew Tanenbaum", 3),
    ],
    8002: [  # UCAD
        ("978-2-7071-1234-2", "Nations nègres et culture", "Cheikh Anta Diop", 3),
        (
            "978-1-4920-4313-7",
            "Designing Data-Intensive Applications",
            "Martin Kleppmann",
            3,
        ),
    ],
    8003: [  # UADB
        ("978-2-7087-0350-6", "Une si longue lettre", "Mariama Bâ", 3),
        ("978-1-4919-3611-9", "Kafka: The Definitive Guide", "Gwen Shapira", 3),
    ],
}


def post(url, body):
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        if e.code == 409:
            return None  # déjà présent : on ignore
        raise


for port, books in DATA.items():
    for isbn, title, author, nb_copies in books:
        book = post(
            f"http://localhost:{port}/api/v1/books",
            {"isbn": isbn, "title": title, "author": author},
        )
        if book is None:
            print(f"[{port}] déjà présent : {title}")
            continue
        for i in range(1, nb_copies + 1):
            post(
                f"http://localhost:{port}/api/v1/books/{book['id']}/copies",
                {"copy_code": f"{isbn}-EX{i}"},
            )
        print(f"[{port}] ajouté : {title} ({nb_copies} exemplaire(s))")
