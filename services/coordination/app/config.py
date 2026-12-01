"""Configuration du service de coordination (le service central)."""

import os

SERVICE_NAME = "coordination"
PORT = 8000
MAX_QUOTA = 5  # règle métier : 5 emprunts actifs maximum sur tout le réseau

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://srbi:srbi@localhost:5433/srbi_coordination"
)
# Étape 11 : le référentiel central des auteurs a SA propre base.
REFERENTIEL_DATABASE_URL = os.environ.get(
    "REFERENTIEL_DATABASE_URL", "postgresql+psycopg://srbi:srbi@localhost:5433/srbi_referentiel"
)
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://srbi:srbi@localhost:5672/%2F")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
# Étape 12 : API d'administration de RabbitMQ (la même que l'interface sur le port 15672)
RABBITMQ_API = os.environ.get("RABBITMQ_API", "http://localhost:15672/api")
RABBITMQ_API_AUTH = ("srbi", "srbi")
# Adresses HTTP des universités (recherche fédérée et preuves de réconciliation)
UNIVERSITY_URLS = {
    "UGB": "http://localhost:8001",
    "UCAD": "http://localhost:8002",
    "UADB": "http://localhost:8003",
}

# Mettre CONSUMER_ENABLED=false pour simuler une coordination qui ne lit plus ses réponses.
CONSUMER_ENABLED = os.environ.get("CONSUMER_ENABLED", "true").lower() == "true"

# Authentification (étape 8). Tant que c'est false, on simule l'utilisateur avec des en-têtes.
AUTH_ENABLED = os.environ.get("AUTH_ENABLED", "false").lower() == "true"
KEYCLOAK_ISSUER = os.environ.get("KEYCLOAK_ISSUER", "http://localhost:8080/realms/srbi")
KEYCLOAK_AUDIENCE = "srbi-api"
