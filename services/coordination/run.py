"""Lance le service de coordination sur http://localhost:8000

python run.py                      -> normal (utilisateur simulé, sans Keycloak)
python run.py --auth               -> avec Keycloak (étape 8)
python run.py --sans-consommateur  -> ne lit pas les réponses (test de l'étape 7)
"""

import os
import sys

import uvicorn

if "--sans-consommateur" in sys.argv:
    os.environ["CONSUMER_ENABLED"] = "false"
if "--auth" in sys.argv:
    os.environ["AUTH_ENABLED"] = "true"

if __name__ == "__main__":
    uvicorn.run("app.main:app", host="127.0.0.1", port=8000)
