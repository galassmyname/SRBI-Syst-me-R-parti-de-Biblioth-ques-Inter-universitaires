# Étapes 0 et 1 : installer les outils et lancer l'infrastructure

## Étape 0 : les outils à installer

| Outil | Pourquoi | Vérifier dans un terminal |
|---|---|---|
| Docker Desktop | Lancer PostgreSQL, RabbitMQ et Kafka sans les installer un par un | `docker --version` |
| Python 3.12+ | Écrire nos services (FastAPI) | `python --version` |
| Node.js 20+ | Le frontend Next.js (étape 9) | `node --version` |
| Git | Récupérer le code à chaque étape | `git --version` |
| VS Code | Éditer le code | |

Sous Windows, installe Docker Desktop avec l'option **WSL 2** et lance-le avant de continuer.

## Étape 1 : l'infrastructure

### Le concept

Notre système a besoin de trois « briques » qui ne sont pas du code à nous :

- **PostgreSQL** : les bases de données. On en crée 5, comme dans le cahier des charges :
  `srbi_ugb`, `srbi_ucad`, `srbi_uadb` (une par université), `srbi_coordination` (réservations, quota, sagas)
  et `srbi_referentiel` (auteurs communs). Une seule instance PostgreSQL suffit pour héberger les 5 bases ;
  ce qui compte, c'est que chaque service n'utilise **que sa propre base**.
- **RabbitMQ** : le broker pour les **commandes** (« crée ce prêt », « enregistre ce retour »).
- **Kafka** : le journal pour les **événements** (« le prêt a été confirmé »), que plusieurs services peuvent relire.

Docker Compose décrit ces briques dans un seul fichier, `docker-compose.yml`, et les lance d'une commande.
Chaque bloc sous `services:` est un conteneur. Lis les commentaires du fichier : chaque ligne est expliquée.

Deux points à retenir pour Kafka :
- On utilise le mode **KRaft** : Kafka gère lui-même son cluster, plus besoin de ZooKeeper.
- Il a deux « adresses » (listeners) : `kafka:29092` pour les autres conteneurs, `localhost:9092` pour
  nos services Python lancés sur ta machine.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` : on créera nos topics nous-mêmes, volontairement.

### À faire

```bash
cd srbi
docker compose up -d        # lance tout en arrière-plan
docker compose ps           # tout doit être "Up" (postgres et rabbitmq "healthy")
```

Le premier lancement télécharge les images, ça peut prendre quelques minutes.

### Vérifier que tout marche

1. **Les 5 bases**
   ```bash
   docker exec srbi-postgres psql -U srbi -c "\l"
   ```
   Tu dois voir `srbi_ugb`, `srbi_ucad`, `srbi_uadb`, `srbi_coordination`, `srbi_referentiel`.

2. **RabbitMQ** : ouvre http://localhost:15672 (utilisateur `srbi`, mot de passe `srbi`).
   Va dans l'onglet **Exchanges** : ceux qui existent sont créés par défaut. Les nôtres arriveront à l'étape 4.

3. **Kafka** : crée un topic de test, puis regarde-le dans l'interface http://localhost:8085
   ```bash
   docker exec srbi-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test --partitions 3
   ```
   Dans l'interface, ouvre **Topics > test** : tu vois ses **3 partitions**. C'est ce qu'on a expliqué
   dans la présentation.

4. **Bonus pour comprendre Kafka** : ouvre deux terminaux.
   - Terminal 1 (lecteur) :
     ```bash
     docker exec -it srbi-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning
     ```
   - Terminal 2 (écrivain), tape quelques lignes puis Entrée :
     ```bash
     docker exec -it srbi-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test
     ```
   Les lignes apparaissent dans le terminal 1. Arrête le lecteur (Ctrl+C) et relance-le :
   **il relit tout depuis le début**. C'est la différence clé avec RabbitMQ, où un message lu et
   acquitté disparaît.

### Arrêter

```bash
docker compose stop        # arrête, garde les données
docker compose down -v     # supprime tout, y compris les données (repartir de zéro)
```

### Questions qu'un jury peut poser

- *Pourquoi 5 bases et pas une ?* Chaque université reste maîtresse de ses données ; le service central ne
  stocke que ce qu'il faut pour les règles communes (quota, réservations).
- *Pourquoi deux brokers ?* RabbitMQ distribue des tâches (le message disparaît après traitement) ;
  Kafka conserve un historique relisable par plusieurs services.
