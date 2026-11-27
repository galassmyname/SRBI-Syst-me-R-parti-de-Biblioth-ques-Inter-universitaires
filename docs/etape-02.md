# Étape 2 : le service université (FastAPI)

## Le concept

Chaque université (UGB, UCAD, UADB) a **sa propre bibliothèque** : ses livres, ses exemplaires, ses prêts,
dans **sa propre base**. On écrit **un seul code** et on le lance **trois fois**, avec une configuration
différente à chaque fois :

| Lancement | Université | Base | Adresse |
|---|---|---|---|
| `python run.py ugb` | UGB | `srbi_ugb` | http://localhost:8001 |
| `python run.py ucad` | UCAD | `srbi_ucad` | http://localhost:8002 |
| `python run.py uadb` | UADB | `srbi_uadb` | http://localhost:8003 |

C'est exactement l'idée du cahier des charges : chaque université reste **autonome** et maîtresse de ses données.

### Les trois tables

- **books** : un ouvrage (ISBN, titre, auteur)
- **copies** : un exemplaire physique. Un ouvrage peut avoir plusieurs exemplaires. Statut `AVAILABLE` ou `BORROWED`.
- **loans** : un prêt. On stocke `global_student_id`, un identifiant **pseudonyme** : pas de nom d'étudiant
  dans la base (principe de confidentialité du cahier).

### Les fichiers, dans l'ordre de lecture

| Fichier | Rôle |
|---|---|
| `app/config.py` | Quelle université suis-je ? Quelle base, quel port ? |
| `app/db.py` | La connexion à PostgreSQL avec SQLAlchemy |
| `app/models.py` | Les tables, écrites comme des classes Python |
| `app/schemas.py` | La forme du JSON reçu et renvoyé (Pydantic le vérifie tout seul) |
| `app/main.py` | Les routes de l'API |
| `run.py` | Lance le service pour une université donnée |
| `seed.py` | Ajoute des livres de démonstration dans les trois universités |

### Deux idées importantes dans `main.py`

1. **Le verrou** `with_for_update()` dans `create_loan` : quand deux étudiants demandent le même exemplaire
   au même moment, PostgreSQL bloque le second jusqu'à ce que le premier ait fini. Le second reçoit alors
   `409 Exemplaire déjà emprunté`. On évite ainsi le **double emprunt**.
2. **Le retour rejoué** dans `return_loan` : si on rend deux fois le même prêt, la deuxième fois ne change
   rien. C'est un premier exemple d'**idempotence** (on y reviendra beaucoup à l'étape 5).

## À faire

L'infrastructure de l'étape 1 doit tourner (`docker compose up -d`).

1. Copie le dossier `services/universite` dans ton dossier `srbi` :
   ```
   srbi/
   ├── docker-compose.yml
   ├── infra/
   └── services/
       └── universite/
           ├── app/ (config.py, db.py, models.py, schemas.py, main.py, __init__.py)
           ├── requirements.txt
           ├── run.py
           └── seed.py
   ```
2. Crée un environnement Python et installe les dépendances (une seule fois) :
   ```bash
   cd services/universite
   python -m venv .venv
   ```
   Active-le :
   - Windows (PowerShell) : `.venv\Scripts\Activate.ps1`
   - Mac / Linux : `source .venv/bin/activate`

   Puis :
   ```bash
   pip install -r requirements.txt
   ```
3. Ouvre **trois terminaux** dans `services/universite` (active le `.venv` dans chacun) et lance :
   ```bash
   python run.py ugb      # terminal 1
   python run.py ucad     # terminal 2
   python run.py uadb     # terminal 3
   ```
4. Dans un quatrième terminal, ajoute les livres de démonstration :
   ```bash
   python seed.py
   ```

## Vérifier que ça marche

FastAPI génère une **documentation interactive** : ouvre http://localhost:8002/docs (UCAD).

1. `GET /api/v1/books` > **Try it out** > **Execute** : tu vois les livres de l'UCAD et leurs exemplaires.
   Copie l'`id` d'un exemplaire (dans `copies`).
2. `POST /api/v1/loans` avec :
   ```json
   { "copy_id": "COLLE-ICI-L-ID", "global_student_id": "stu-001" }
   ```
   Réponse `201` : le prêt est créé, statut `ACTIVE`.
3. Refais **exactement** la même requête : réponse `409`, l'exemplaire est déjà emprunté.
4. `POST /api/v1/loans/{loan_id}/return` avec l'`id` du prêt : statut `RETURNED`. Refais-le : toujours `200`,
   rien ne change.
5. Ouvre http://localhost:8003/docs (UADB) et cherche `GET /api/v1/books?q=kafka` : tu ne vois que
   les livres de l'UADB. Chaque université ne connaît que ses données.

## Ce qui manque encore (c'est voulu)

Pour l'instant, n'importe qui peut emprunter autant qu'il veut directement auprès d'une université.
Il n'y a **pas de quota global** : l'UCAD ne sait pas que l'étudiant a déjà 3 livres à l'UGB.
C'est le rôle du **service de coordination**, à l'étape 3. Puis, à l'étape 4, les prêts n'arriveront plus
par HTTP mais par **RabbitMQ**.

## Questions qu'on peut te poser

- *Pourquoi le même code pour trois universités ?* Les règles locales sont les mêmes ; seule la configuration
  change. Ajouter une quatrième université = une ligne dans `config.py`.
- *Comment évitez-vous qu'un exemplaire soit prêté deux fois ?* Verrou de ligne (`SELECT ... FOR UPDATE`)
  et changement de statut dans la même transaction que la création du prêt.
