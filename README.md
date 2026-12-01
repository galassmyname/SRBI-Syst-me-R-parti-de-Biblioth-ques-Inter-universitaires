# SRBI : Système Réparti de Bibliothèques Inter-universitaires

Projet de fin de module, Master 2 Systèmes d'Information, UADB (Développement web avancé / Systèmes répartis).

**Sujet A : Event-Driven Architecture avec RabbitMQ et Kafka pour la communication inter-services.**

Binôme : Seyni Dansokho et Serigne Fallou Mbaye.

Le SRBI relie les bibliothèques de trois universités (UGB, UCAD, UADB). Un étudiant peut emprunter un livre dans n'importe quelle université du réseau, avec une règle globale : **5 emprunts actifs au maximum sur tout le réseau**. Chaque université garde son propre service et sa propre base de données ; elles communiquent par messages, pas par appels directs.

---

## 1. Architecture

```
 Navigateur (Next.js :3000) ──── Keycloak :8080 (connexion OIDC, jeton JWT)
        │
        ▼  HTTP + jeton
 Coordination (FastAPI :8000) ── base srbi_coordination (réservations, quota, sagas, outbox)
        │                 ▲
        │ commandes       │ réponses
        ▼                 │
   RabbitMQ :5672  (srbi.commands / srbi.replies / srbi.dlq)
        │                 ▲
        ▼                 │
 Université UGB :8001   UCAD :8002   UADB :8003   (une base chacune)
        │
        └──── événements métier ────►  Kafka :9092, topic srbi.events
                                          │
                                          ▼
                                   Historique (consommateur Kafka)
```

| Rôle | Technologie | Pourquoi |
|------|-------------|----------|
| Commandes (« crée ce prêt », « enregistre ce retour ») | **RabbitMQ** | Une commande a un seul destinataire, doit être exécutée une fois puis disparaît. Accusé de réception (ack), file de lettres mortes (DLQ). |
| Événements (« un prêt a été créé ») | **Kafka** | Journal durable : les événements restent, plusieurs lecteurs indépendants, on peut tout relire (replay). |
| Identité | **Keycloak** (OIDC) | Connexion unique, rôles STUDENT / LIBRARIAN / SRBI_ADMIN, université de l'utilisateur dans le jeton. |
| Services | **FastAPI** + SQLAlchemy | Un même code « université » lancé trois fois, un service de coordination. |
| Données | **PostgreSQL 16** | 5 bases : srbi_ugb, srbi_ucad, srbi_uadb, srbi_coordination, srbi_referentiel. |
| Interface | **Next.js 15** + keycloak-js | Vues étudiant, bibliothécaire, administrateur. |

### Patterns mis en œuvre

- **Transactional Outbox** : le message à envoyer est écrit dans la base dans la *même transaction* que la donnée métier, puis un relais le publie. Aucun message perdu si le broker est en panne.
- **Inbox (idempotence)** : chaque message reçu est noté par son `message_id` ; un doublon est ignoré. Livraison « au moins une fois » + consommateur idempotent = effet « exactement une fois ».
- **Saga** : deux états suivis. La réservation (`PENDING`, `COMMITTED`, `UNKNOWN`, `ABORTED`, `RETURNED`) et la saga (`STARTED`, `LOCAL_PENDING`, `COMPLETED`, `ABORTED`, `REQUIRES_RECONCILIATION`).
- **Quota global** : verrou `SELECT ... FOR UPDATE` sur le compteur de l'étudiant, pour que deux demandes simultanées ne dépassent pas 5.
- **Réconciliation automatique** : toutes les 30 s, une réservation sans réponse depuis 60 s passe en `UNKNOWN` (quota conservé), puis l'université est interrogée (preuve HTTP). Une absence de trace n'annule la réservation qu'après un délai de grâce de 15 minutes. Une preuve contradictoire est signalée sans modification automatique.
- **Retry puis Dead Letter Queue** : une erreur temporaire est retentée (4 essais espacés de 5 s, via une file à TTL) ; une erreur permanente ou un échec répété part dans `srbi.dlq`.
- **Référentiel central répliqué** : les auteurs sont déclarés une fois (base `srbi_referentiel`) et répliqués dans chaque université par Kafka (topic compacté `srbi.referentiel`, idempotence par numéro de version).
- **Événement porteur d'état** : la confirmation de prêt transporte le titre et l'échéance, la coordination n'a pas besoin de rappeler l'université.
- **Supervision** : état des services, files RabbitMQ, retard (lag) des groupes Kafka, outbox en attente, sans donnée personnelle.

---

## 2. Structure du dépôt

```
SRBI/
├── docker-compose.yml          # PostgreSQL, RabbitMQ, Kafka, Kafka UI, Keycloak
├── infra/
│   ├── init-db.sql             # crée les 5 bases
│   └── keycloak/srbi-realm.json  # realm "srbi" importé au démarrage (utilisateurs, rôles, clients)
├── services/
│   ├── universite/             # un seul code pour UGB, UCAD et UADB
│   │   ├── app/                # config, modèles, messagerie, handlers, API,
│   │   │                       # replication.py (copie locale des auteurs via Kafka)
│   │   ├── run.py              # python run.py ugb | ucad | uadb
│   │   ├── seed.py             # auteurs (référentiel) puis ouvrages de démonstration
│   │   └── requirements.txt
│   ├── coordination/           # service central : quota, saga, outbox, réconciliation, auth
│   │   ├── app/                # saga.py, reconciliation.py, auth.py, catalog.py (passerelle
│   │   │                       # bibliothécaire), referentiel.py (auteurs), supervision.py
│   │   ├── run.py              # options --auth et --sans-consommateur
│   │   └── requirements.txt
│   └── historique/
│       └── historique.py       # consommateur Kafka (journal des événements)
├── tests/
│   ├── conftest.py             # outils communs (jetons Keycloak, attente asynchrone)
│   ├── test_securite.py        # jetons invalides, audience, émetteur, rôles
│   ├── test_quota.py           # quota global (§11.7), retour à la bibliothèque propriétaire
│   ├── test_catalogue.py       # catalogue, auteurs, réplication Kafka
│   ├── test_messagerie.py      # Inbox, DLQ, Kafka, supervision, retry
│   └── test_messages.py        # script de démonstration (doublon, DLQ, retry)
└── frontend/                   # Next.js
    ├── lib/                    # keycloak.ts, api.ts
    └── app/                    # page.tsx, components/ (Student, Librarian, Admin, AuthProvider)
```

---

## 3. Prérequis

- **Docker Desktop** (lancé avant de commencer)
- **Python 3.11 ou plus récent**
- **Node.js 20 ou plus récent** (avec npm)
- **Git**

Ports utilisés sur la machine : 3000, 5433, 5672, 8000 à 8003, 8080, 8085, 9092, 15672. Ils doivent être libres.

> PostgreSQL Docker est exposé sur le port **5433** (et non 5432) pour ne pas entrer en conflit avec un PostgreSQL déjà installé sur la machine.

Les commandes ci-dessous sont écrites pour **Git Bash sous Windows**. Sous macOS ou Linux, remplace `source .venv/Scripts/activate` par `source .venv/bin/activate`, et `python` par `python3` si besoin.

---

## 4. Installation (une seule fois)

### 4.1 Récupérer le projet

```bash
git clone https://github.com/<compte>/<depot>.git SRBI
cd SRBI
```

### 4.2 Démarrer l'infrastructure

```bash
docker compose up -d
docker compose ps
```

Attendre que tout soit `running` / `healthy` (Keycloak met environ 30 à 60 secondes la première fois). Le conteneur `kafka-init` s'arrête normalement après avoir créé le topic `srbi.events`.

### 4.3 Environnement Python du service université

```bash
cd services/universite
python -m venv .venv
source .venv/Scripts/activate
pip install -r requirements.txt
deactivate
cd ../..
```

### 4.4 Environnement Python du service de coordination

Ce même environnement sert aussi pour `historique.py` et pour les tests.

```bash
cd services/coordination
python -m venv .venv
source .venv/Scripts/activate
pip install -r requirements.txt
deactivate
cd ../..
```

### 4.5 Dépendances du frontend

```bash
cd frontend
npm install
cd ..
```

---

## 5. Lancer l'application

Il faut **6 terminaux** Git Bash, tous ouverts à la racine du projet `SRBI/`. Docker doit déjà tourner (`docker compose up -d`).

| Terminal | Commande | Adresse |
|----------|----------|---------|
| 1. UGB | `cd services/universite && source .venv/Scripts/activate && python run.py ugb` | http://localhost:8001/docs |
| 2. UCAD | `cd services/universite && source .venv/Scripts/activate && python run.py ucad` | http://localhost:8002/docs |
| 3. UADB | `cd services/universite && source .venv/Scripts/activate && python run.py uadb` | http://localhost:8003/docs |
| 4. Coordination | `cd services/coordination && source .venv/Scripts/activate && python run.py --auth` | http://localhost:8000/docs |
| 5. Historique | `cd services/coordination && source .venv/Scripts/activate && python ../historique/historique.py` | (affichage dans le terminal) |
| 6. Frontend | `cd frontend && npm run dev` | http://localhost:3000 |

Les tables sont créées automatiquement au premier démarrage de chaque service.

### Charger les livres de démonstration (première fois seulement)

Quand les terminaux 1 à 4 tournent (les universités **et** la coordination), dans un 7e terminal :

```bash
cd services/universite && source .venv/Scripts/activate && python seed.py
```

Le script crée 6 auteurs dans le référentiel central (connecté à Keycloak comme `admin-srbi`), attend qu'ils soient répliqués par Kafka dans les 3 universités, puis donne à chaque université 2 ouvrages avec 3 exemplaires chacun.

### Interfaces d'administration

| Outil | Adresse | Identifiants |
|-------|---------|--------------|
| Application SRBI | http://localhost:3000 | voir comptes ci-dessous |
| RabbitMQ Management | http://localhost:15672 | srbi / srbi |
| Kafka UI | http://localhost:8085 | (aucun) |
| Console Keycloak | http://localhost:8080 | admin / admin |
| API coordination (Swagger) | http://localhost:8000/docs | |

### Comptes de test (mot de passe : `srbi123`)

| Utilisateur | Rôle | Université |
|-------------|------|------------|
| etudiant1 | Étudiant | UGB |
| etudiant2 | Étudiant | UCAD |
| biblio-ugb | Bibliothécaire | UGB |
| biblio-ucad | Bibliothécaire | UCAD |
| biblio-uadb | Bibliothécaire | UADB |
| admin-srbi | Administrateur réseau | |

> Astuce : pour changer d'utilisateur, utilise le bouton de déconnexion, ou une fenêtre de navigation privée par utilisateur.

---

## 6. Scénarios de test

### Test 1 : emprunt inter-universitaire (parcours nominal)

1. Se connecter sur http://localhost:3000 avec **etudiant1** (UGB).
2. Dans le catalogue fédéré, emprunter un livre de l'**UCAD** (par exemple *Designing Data-Intensive Applications*).
3. La réservation passe de `PENDING` à `COMMITTED` en une ou deux secondes. Le quota affiche 1 / 5.
4. Vérifier :
   - **Terminal 5 (historique)** : les événements `LoanReservationCreated`, `QuotaReserved`, `LoanCreated` puis `LoanReservationCommitted` apparaissent.
   - **RabbitMQ** (Queues) : un message est passé par `univ.ucad.commands` puis `coordination.replies`.
   - **Kafka UI** : topic `srbi.events`, onglet Messages.

### Test 2 : quota global de 5

1. Toujours avec etudiant1, emprunter 5 livres au total (dans plusieurs universités).
2. Le **6e emprunt est refusé** avec un message de quota atteint. Aucune commande n'est envoyée aux universités.

### Test 3 : retour à la bibliothèque propriétaire

1. Se connecter avec **biblio-ucad**.
2. La liste montre les prêts en cours de l'UCAD ; cliquer sur « Enregistrer le retour ».
3. La réservation passe à `RETURNED`, les événements `LoanReturned`, `LoanReservationReturned` et `QuotaReleased` apparaissent dans l'historique, et le quota d'etudiant1 redescend.
4. Un bibliothécaire d'une autre université (biblio-ugb) ne voit pas ce prêt : le retour se fait à la bibliothèque propriétaire.

### Test 4 : vue administrateur

Se connecter avec **admin-srbi** : universités en ligne, état de RabbitMQ et Kafka, files et consommateurs, retard des groupes Kafka, outbox en attente, réservations (état et saga), historique des réconciliations.

Démo de panne : arrêter l'UCAD. Après 5 s, elle passe en rouge, et `univ.ucad.commands` affiche 0 consommateur. Un emprunt UCAD reste en attente dans la file. À la relance, tout repart.

### Test 5 : résilience (panne d'une université)

1. Arrêter le terminal 2 (UCAD) avec Ctrl+C.
2. Avec etudiant1, emprunter un livre de l'UCAD. La réservation reste `PENDING` : la commande attend dans la file `univ.ucad.commands` (visible dans RabbitMQ).
3. Relancer UCAD (`python run.py ucad`). Le message est consommé et la réservation passe à `COMMITTED`. **Aucune demande perdue.**

### Test 6 : réponse perdue et réconciliation

1. Arrêter la coordination (terminal 4) et la relancer **sans consommateur** :
   `python run.py --auth --sans-consommateur`
2. Faire un emprunt : l'université crée le prêt, mais la coordination ne lit pas la réponse. La réservation reste `PENDING` / `LOCAL_PENDING`.
3. Attendre environ 1 min 30, **sans rien faire** : la réservation passe en `UNKNOWN` / `REQUIRES_RECONCILIATION`, puis la réconciliation automatique demande la preuve à l'université, trouve le prêt et confirme la réservation (`COMMITTED` / `COMPLETED`). Le bouton « Lancer la réconciliation » de l'admin permet de forcer sans attendre les 30 s.

> Si l'université n'a **aucune trace** du prêt, la coordination n'annule pas tout de suite : elle attend un délai de grâce de **15 minutes** (le message est peut-être encore en route), puis annule et libère le quota.

4. Relancer ensuite la coordination normalement (`python run.py --auth`) : l'ancienne réponse restée dans RabbitMQ est lue et ignorée (`commit ignoré : déjà COMMITTED`).

### Test 7 : doublon (Inbox) et DLQ, en ligne de commande

UGB doit tourner (terminal 1). Dans un terminal :

```bash
cd services/coordination && source .venv/Scripts/activate
python ../../tests/test_messages.py            # ajouter --retry pour le test de panne de PostgreSQL
```

Résultat attendu :
- `Test doublon : 1 prêt(s) créé(s) pour 2 messages identiques` : l'Inbox a ignoré le doublon.
- `Test DLQ : n -> n+1 message(s) dans srbi.dlq` : le message invalide est parti dans la file de lettres mortes (visible dans RabbitMQ, file `srbi.dlq`).

### Test 8 : relire l'historique (replay Kafka)

```bash
cd services/coordination && source .venv/Scripts/activate
python ../historique/historique.py --rejouer
```

Tous les événements depuis le début sont réaffichés, même ceux déjà lus : avec Kafka, lire un message ne le supprime pas.

### Test 9 : réplication des auteurs et rattrapage

1. Avec **biblio-uadb**, ajouter un auteur dans le formulaire « Ajouter l'auteur », puis un ouvrage avec cet auteur.
2. Ouvrir http://localhost:8001/api/v1/authors (puis 8002 et 8003) : chaque université a sa copie, avec le même `id`.
3. Arrêter l'UCAD, modifier un auteur (`PUT /api/v1/referentiel/authors/{id}` dans Swagger), relancer l'UCAD : ses logs affichent `AuthorUpdated … appliqué (version 2)`.

---

## 7. Tests automatisés (pytest)

La suite `tests/` contient 24 tests d'intégration : sécurité (§11.2), quota global (§11.7), catalogue et réplication, RabbitMQ, Kafka et supervision. Tout doit tourner (Docker, les 3 universités, la coordination **avec `--auth`**, `seed.py` déjà lancé une fois). Puis :

```bash
cd services/coordination && source .venv/Scripts/activate
pip install -r requirements.txt      # installe pytest (une seule fois)
python -m pytest ../../tests
```

Résultat attendu : `23 passed, 1 skipped` en une minute environ. Le test sauté est celui du retry, qui arrête vraiment PostgreSQL. Pour l'inclure :

```bash
SRBI_DOCKER_TESTS=1 python -m pytest ../../tests
```

---

## 8. Mode sans Keycloak (tests API rapides)

Lancer la coordination sans `--auth` : `python run.py`. L'utilisateur est alors simulé par des en-têtes HTTP (`X-Dev-User`, `X-Dev-Roles`, `X-Dev-University`), ce qui permet de tester l'API dans Swagger (http://localhost:8000/docs) sans se connecter. Le frontend, lui, a besoin de `--auth`.

---

## 9. Arrêter et réinitialiser

```bash
# Arrêter les services Python et le frontend : Ctrl+C dans chaque terminal

docker compose down        # arrête l'infrastructure, garde les données
docker compose down -v     # arrête ET efface toutes les données (bases, files, topics)
```

Après un `down -v`, relancer `docker compose up -d`, les services (universités **et** coordination), puis `python seed.py`.

---

## 10. Problèmes fréquents

| Symptôme | Cause et solution |
|----------|-------------------|
| `authentification par mot de passe échouée pour l'utilisateur « srbi »` | Le programme parle à un PostgreSQL installé sur la machine (port 5432). Le projet utilise le port **5433** : vérifier `docker compose ps` et que `DATABASE_URL` n'est pas redéfinie. |
| `Connection refused` sur 5672 ou 9092 | Docker n'est pas lancé ou les conteneurs démarrent encore. Attendre et vérifier `docker compose ps`. |
| Page blanche ou boucle de connexion sur :3000 | Keycloak n'est pas encore prêt (attendre 1 minute) ou la coordination n'est pas lancée avec `--auth`. |
| `401 Unauthorized` dans le frontend | Coordination lancée sans `--auth`, ou jeton expiré : se déconnecter puis se reconnecter. |
| Erreur TypeScript « differs only in casing » | Un fichier a été créé avec la mauvaise casse (ex. `librarian.tsx`). Le renommer exactement (`Librarian.tsx`) en passant par un nom temporaire, puis redémarrer le serveur TS de VS Code. |
| Réservation bloquée en `PENDING` puis `UNKNOWN` | L'université concernée n'est pas lancée, ou la coordination tourne en `--sans-consommateur`. La réconciliation automatique la règle dès que l'université répond. |
| « Auteur inconnu ici (réplication en cours ?) » | L'auteur vient d'être créé et n'est pas encore arrivé par Kafka dans l'université : réessayer une seconde plus tard. Si ça dure, vérifier que Kafka tourne. |
| `seed.py` : « les auteurs ne sont pas arrivés » | La coordination ou Kafka ne tourne pas. Lancer la coordination avant `seed.py`. |
| Une colonne manque (`UndefinedColumn`) | Le code a changé de modèle : `docker compose down -v`, `up -d`, relancer, `seed.py`. |
| `source .venv/Scripts/activate` introuvable | Sous macOS/Linux, utiliser `source .venv/bin/activate`. |

---

## 11. Technologies et versions

PostgreSQL 16 · RabbitMQ 3.13 · Apache Kafka 3.8 (mode KRaft, sans ZooKeeper) · Kafka UI 0.7.2 · Keycloak 26.0.7 · Python : FastAPI 0.115, SQLAlchemy 2.0, psycopg 3, pika 1.3, kafka-python 2.0, PyJWT · Next.js 15.1 · React 19 · keycloak-js 26.
