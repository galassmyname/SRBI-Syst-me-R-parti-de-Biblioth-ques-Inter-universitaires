"""Configuration du service d'une université (UGB, UCAD, UADB)."""

import os

UNIVERSITIES = {
    "UGB": {
        "name": "Université Gaston Berger",
        "port": 8001,
        "db": "srbi_ugb",
    },
    "UCAD": {
        "name": "Université Cheikh Anta Diop",
        "port": 8002,
        "db": "srbi_ucad",
    },
    "UADB": {
        "name": "Université Alioune Diop de Bambey",
        "port": 8003,
        "db": "srbi_uadb",
    },
}

UNIVERSITY_CODE = os.environ.get("UNIVERSITY_CODE", "UGB").upper()
_UNI = UNIVERSITIES.get(UNIVERSITY_CODE, UNIVERSITIES["UGB"])

UNIVERSITY_NAME = _UNI["name"]
PORT = int(os.environ.get("PORT", _UNI["port"]))
SERVICE_NAME = f"universite-{UNIVERSITY_CODE.lower()}"

DATABASE_URL = os.environ.get(
    "DATABASE_URL", f"postgresql+psycopg://srbi:srbi@localhost:5433/{_UNI['db']}"
)
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://srbi:srbi@localhost:5672/%2F")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

AUTH_ENABLED = os.environ.get("AUTH_ENABLED", "false").lower() == "true"
KEYCLOAK_ISSUER = os.environ.get("KEYCLOAK_ISSUER", "http://localhost:8080/realms/srbi")
KEYCLOAK_AUDIENCE = "srbi-api"
