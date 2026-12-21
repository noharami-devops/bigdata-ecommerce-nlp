# Analyse NLP des avis clients e-commerce

**Projet 20 — Architecture Big Data | Master DevOps & Cloud**

![Data Engineering](https://img.shields.io/badge/Data%20Engineering-valid%C3%A9-22863a) ![NLP](https://img.shields.io/badge/NLP-%C3%A0%20compl%C3%A9ter-lightgrey) ![Analytics](https://img.shields.io/badge/Analytics-%C3%A0%20compl%C3%A9ter-lightgrey)

## Présentation du projet

Les plateformes e-commerce génèrent de nombreux avis textuels dont l'exploitation manuelle est difficile. Ce projet vise à construire une chaîne Big Data capable de simuler leur arrivée continue, de détecter les sentiments et les thèmes exprimés, puis de restituer des indicateurs de satisfaction par produit et par jour.

Le projet distingue l'entraînement sur des données historiques (batch) et l'exploitation des nouveaux événements (streaming). La première contribution est opérationnelle sur un environnement Docker local ; les modèles et la restitution analytique seront ajoutés dans les contributions suivantes.

## Sommaire

- [Architecture globale](#architecture-globale)
- [Partie I — Data Engineering](#partie-i--data-engineering)
- [Partie II — NLP et Machine Learning](#partie-ii--nlp-et-machine-learning)
- [Partie III — Streaming Analytics et visualisation](#partie-iii--streaming-analytics-et-visualisation)
- [Organisation Git](#organisation-git)

## Architecture globale

```mermaid
flowchart TD
    CSV[Amazon Fine Food Reviews] --> P[Producteur Python]
    P --> K[Kafka : ecommerce.reviews]
    K --> S[Spark Structured Streaming]
    S --> R[HDFS : Parquet]
    CSV --> H[HDFS : historique CSV]
    H -.-> ML[Spark MLlib : TF-IDF, classification, LDA]
    ML -.-> M[HDFS : modèles]
    K -.-> A[Streaming analytique]
    M -.-> A
    A -.-> T[HDFS : résultats analytiques]
    T -.-> V[Hive : agrégations SQL]
    V -.-> Z[Zeppelin : dashboard]
    PG[(PostgreSQL)] --> HM[Hive Metastore]
    HM --> V
    R --> C[Tests de qualité Spark]
```

Les traits pleins représentent les flux ou composants mis en place ; les pointillés représentent les traitements prévus. Hive a déjà été validé sur un jeu Parquet de test, mais pas encore sur les prédictions NLP. PostgreSQL stocke les métadonnées Hive, non les avis clients.

| Contribution | Branche | État |
|---|---|---|
| Infrastructure et ingestion | `feature/data-engineering` | Validée et intégrée |
| NLP et Machine Learning | `feature/nlp-ml` | À compléter |
| Streaming Analytics et visualisation | `feature/streaming-analytics` | À compléter |

## Partie I — Data Engineering

### 1. Dataset et contrat de données

Source : [Amazon Fine Food Reviews — SNAP / Kaggle](https://www.kaggle.com/datasets/snap/amazon-fine-food-reviews).

Le fichier historique contient **568 454 avis**, 10 colonnes et 300 904 694 octets (287 Mio). Les avis sont historiques : leur date d'origine est conservée séparément de la date de réinjection dans Kafka. Le dataset ne fournit pas de catégorie produit explicite ; l'agrégation par produit est donc directement réalisable, contrairement à une agrégation par catégorie qui nécessiterait un enrichissement.

![Source du dataset Amazon Fine Food Reviews sur Kaggle.](docs/screenshots/data-engineering/01-dataset.png)

*Source du dataset Amazon Fine Food Reviews sur Kaggle.*

| Champ CSV | Signification |
|---|---|
| Id | Identifiant de l'avis |
| ProductId | Identifiant du produit |
| UserId, ProfileName | Identifiant et nom de profil |
| HelpfulnessNumerator, HelpfulnessDenominator | Votes utiles et votes totaux |
| Score | Note de 1 à 5 |
| Time | Date historique au format Unix |
| Summary, Text | Résumé et texte de l'avis |

### 2. Infrastructure conteneurisée

Docker Compose assure le déploiement reproductible des huit services sur un réseau bridge `bigdata-network`. Les volumes nommés préservent les données HDFS, Kafka et PostgreSQL lors de l'arrêt des conteneurs.

| Service | Version | Fonction | Port hôte |
|---|---|---|---|
| NameNode | Hadoop 3.4.1 | Métadonnées HDFS | 9870, 9000 |
| DataNode | Hadoop 3.4.1 | Blocs HDFS | 9864 |
| Kafka | 3.9.1 | Broker et contrôleur KRaft | 9092 |
| Spark Master | 3.5.5 | Ordonnancement | 8080, 7077, 4040* |
| Spark Worker | 3.5.5 | Exécution des tâches | 8081 |
| PostgreSQL | 15 | Métadonnées Hive | Interne |
| Hive Metastore | 3.1.3 | Catalogue | Interne 9083 |
| HiveServer2 | 3.1.3 | Interface SQL/JDBC | 10000, 10002 |

*4040 : interface de l'application Spark pendant son exécution.* Les ports publiés sont liés à la boucle locale. Spark utilise Scala 2.12 et Java 17 ; Python 3.11.9 et kafka-python 2.2.15 sont utilisés côté producteur Windows.

![Les huit services Docker actifs ; PostgreSQL healthy.](docs/screenshots/data-engineering/02-services.png)

*Les huit services Docker actifs ; PostgreSQL healthy.*

Le worker Spark dispose de deux cœurs et de 1 Gio de mémoire configurée. La capture suivante montre environ 2,56 Gio de mémoire consommée par les huit conteneurs au moment de la mesure, hors autres processus de la machine. Ce relevé ponctuel ne constitue pas un benchmark de charge.

![Consommation CPU et mémoire des conteneurs.](docs/screenshots/data-engineering/03-ressources.png)

*Consommation CPU et mémoire des conteneurs.*

### 3. Stockage HDFS

HDFS sépare la gestion des métadonnées (NameNode) du stockage des blocs (DataNode). Le cluster local comporte un DataNode, avec une taille de bloc de 128 Mio et un facteur de réplication de 1. Cette configuration réduit les besoins matériels mais ne fournit pas de haute disponibilité.

![Interface NameNode : un nœud actif, aucun nœud mort.](docs/screenshots/data-engineering/04-hdfs-overview.png)

*Interface NameNode : un nœud actif, aucun nœud mort.*

| Chemin HDFS | Usage |
|---|---|
| `/ecommerce/raw/historical` | CSV historique |
| `/ecommerce/raw/reviews` | Avis issus de Kafka, en Parquet |
| `/ecommerce/processed` | Données préparées (prévu) |
| `/ecommerce/models` | Modèles NLP (prévu) |
| `/ecommerce/analytics` | Résultats analytiques (prévu) |
| `/ecommerce/checkpoints` | Progression des flux |
| `/ecommerce/warehouse` | Entrepôt Hive |
| `/ecommerce/tests` | Jeux de validation |

![Organisation des répertoires HDFS.](docs/screenshots/data-engineering/05-hdfs-arborescence.png)

*Organisation des répertoires HDFS.*

![Dataset historique et archive du flux dans HDFS.](docs/screenshots/data-engineering/06-hdfs-historique.png)

*Dataset historique et archive du flux dans HDFS.*

La commande `hdfs fsck` confirme que le CSV est réparti en trois blocs : 134 217 728, 134 217 728 et 32 469 238 octets. Aucun bloc manquant ou corrompu n'a été détecté.

![Contrôle d’intégrité HDFS : HEALTHY.](docs/screenshots/data-engineering/07-hdfs-integrite.png)

*Contrôle d’intégrité HDFS : HEALTHY.*

### 4. Collecte événementielle avec Kafka

Le topic `ecommerce.reviews` utilise trois partitions, un broker KRaft et un facteur de réplication de 1. Le producteur `ingestion/producer.py` lit le CSV progressivement, valide les champs essentiels, sérialise les avis en JSON et utilise `product_id` comme clé. Les événements d'un même produit sont dirigés vers la même partition tant que le partitionnement reste inchangé.

Le producteur utilise `acks=all`, des tentatives de réémission et l'idempotence côté producteur. Avec un seul replica, cela ne protège pas contre la perte du broker. L'idempotence ne déduplique pas les relectures volontaires du CSV entre deux exécutions.

![Configuration du topic : trois partitions, réplication 1.](docs/screenshots/data-engineering/08-kafka-topic.png)

*Configuration du topic : trois partitions, réplication 1.*

| Partition | Offset final | Part des 1 000 messages |
|---|---:|---:|
| 0 | 510 | 51,0 % |
| 1 | 179 | 17,9 % |
| 2 | 311 | 31,1 % |
| **Total** | **1 000** | **100 %** |

Les offsets initiaux étaient nuls. La répartition observée est liée à la distribution des clés produit et n'est pas nécessairement uniforme.

![Offsets après publication des 1 000 avis.](docs/screenshots/data-engineering/09-kafka-offsets.png)

*Offsets après publication des 1 000 avis.*

![Consommation de trois événements JSON réels.](docs/screenshots/data-engineering/10-kafka-json.png)

*Consommation de trois événements JSON réels.*

### 5. Ingestion Spark Structured Streaming

Le script `ingestion/kafka_to_hdfs.py` utilise le connecteur `spark-sql-kafka-0-10_2.12:3.5.5`. Il lit Kafka via `kafka:29092`, désérialise le JSON selon un schéma explicite, filtre les enregistrements invalides et écrit les avis valides en Parquet compressé Snappy dans HDFS. Les métadonnées Kafka (partition, offset, timestamp) sont conservées.

Le mode `--once` utilise `availableNow` pour traiter le stock disponible puis terminer ; sans ce paramètre, le traitement est déclenché toutes les dix secondes. Le checkpoint HDFS permet de reprendre les offsets déjà traités. Les messages invalides sont filtrés, et non conservés dans une zone de quarantaine : l'archive actuelle n'est donc pas une copie brute exhaustive des événements.

![Micro-batch Spark : 1 000 entrées, ingestion terminée.](docs/screenshots/data-engineering/11-spark-ingestion.png)

*Micro-batch Spark : 1 000 entrées, ingestion terminée.*

![Spark Master : applications d’ingestion et de validation terminées.](docs/screenshots/data-engineering/12-spark-master.png)

*Spark Master : applications d’ingestion et de validation terminées.*

![Trois fichiers Parquet et journal de métadonnées Spark.](docs/screenshots/data-engineering/13-hdfs-parquet.png)

*Trois fichiers Parquet et journal de métadonnées Spark.*

![Checkpoint persistant : commits, offsets, sources et metadata.](docs/screenshots/data-engineering/14-checkpoint.png)

*Checkpoint persistant : commits, offsets, sources et metadata.*

### 6. Validation et premiers indicateurs

Le script `tests/test_ingestion.py` relit les fichiers Parquet et contrôle le nombre d'avis, les identifiants uniques, les valeurs invalides et les doublons. Les assertions ont réussi sur le lot de démonstration.

| Indicateur | Résultat mesuré |
|---|---:|
| Avis confirmés par le producteur | 1 000 |
| Avis consommés et archivés | 1 000 |
| Identifiants uniques | 1 000 |
| Produits distincts | 207 |
| Avis invalides / doublons | 0 / 0 |
| Durée du producteur | 42,99 s |
| Débit moyen du producteur | 23,26 avis/s |
| Durée du micro-batch Spark | 8,798 s |
| Débit de traitement Spark | 113,64 avis/s |
| Retard Kafka en fin de traitement | 0 |

Les débits concernent deux mesures différentes et ne représentent pas un test de performance de bout en bout sous charge.

![Validation des données : 1 000 avis uniques, aucune anomalie détectée.](docs/screenshots/data-engineering/15-validation.png)

*Validation des données : 1 000 avis uniques, aucune anomalie détectée.*

| Note | Nombre | Proportion |
|---|---:|---:|
| 1 | 98 | 9,8 % |
| 2 | 47 | 4,7 % |
| 3 | 75 | 7,5 % |
| 4 | 138 | 13,8 % |
| 5 | 642 | 64,2 % |

En regroupant les notes 1–2, 3 et 4–5, on obtient respectivement 14,5 % de négatifs, 7,5 % de neutres et 78 % de positifs. Il s'agit de labels dérivés des notes, pas de prédictions NLP. Ce déséquilibre justifie une future évaluation par classe et un F1 macro en complément de l'accuracy.

### 7. Intégration Hive

Hive Metastore utilise PostgreSQL pour le catalogue. HiveServer2 fournit une interface JDBC/Beeline. Une base `ecommerce` et une table externe `spark_test` ont été créées sur un jeu Parquet écrit par Spark dans HDFS. La requête `SELECT COUNT(*) FROM spark_test` retourne 5 000 lignes : il s'agit d'un test technique distinct des 1 000 avis clients.

![Base ecommerce accessible via Beeline.](docs/screenshots/data-engineering/16-hive-database.png)

*Base ecommerce accessible via Beeline.*

![Résultat du comptage SQL sur le jeu de test Spark.](docs/screenshots/data-engineering/17-hive-test-sql.png)

*Résultat du comptage SQL sur le jeu de test Spark.*

### 8. Reproduire la première partie

Prérequis : Docker Desktop en mode conteneurs Linux, Docker Compose, Git, Python 3.11, PowerShell, accès Internet pour les images et dépendances. Les commandes suivantes sont prévues pour un environnement neuf ; ne pas réinitialiser les volumes d'un environnement déjà utilisé.

```powershell
git clone https://github.com/noharami-devops/bigdata-ecommerce-nlp.git
cd bigdata-ecommerce-nlp
git checkout develop
powershell -ExecutionPolicy Bypass -File scripts/setup-hive.ps1
docker compose config --quiet
docker compose up -d namenode datanode kafka spark-master spark-worker metastore-db
```

Attendre que PostgreSQL soit healthy et que le DataNode soit enregistré. Créer les répertoires et initialiser le catalogue Hive **une seule fois sur une base vide** :

```powershell
docker exec bigdata-namenode hdfs dfs -mkdir -p /ecommerce/raw /ecommerce/processed /ecommerce/models /ecommerce/analytics /ecommerce/checkpoints /ecommerce/warehouse /tmp
docker exec bigdata-namenode hdfs dfs -chmod 1777 /tmp
docker compose run --rm --no-deps --entrypoint /opt/hive/bin/schematool hive-metastore -dbType postgres -initSchema
docker compose up -d hive-metastore
```

Attendre que le port interne 9083 soit disponible, puis :

```powershell
docker compose up -d hive-server
docker compose ps
docker exec bigdata-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ecommerce.reviews --partitions 3 --replication-factor 1
```

Télécharger et extraire le dataset Kaggle dans `data/raw/Reviews.csv` (non versionné). Puis :

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker cp data/raw/Reviews.csv bigdata-namenode:/tmp/Reviews.csv
docker exec bigdata-namenode hdfs dfs -mkdir -p /ecommerce/raw/historical
docker exec bigdata-namenode hdfs dfs -put -f /tmp/Reviews.csv /ecommerce/raw/historical/Reviews.csv
docker exec bigdata-namenode rm /tmp/Reviews.csv
.\.venv\Scripts\python.exe ingestion/producer.py --bootstrap-server 127.0.0.1:9092 --limit 1000 --delay 0.01
```

Exécuter le consommateur Spark :

```powershell
docker exec bigdata-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --deploy-mode client `
  --driver-memory 768m --executor-memory 512m `
  --executor-cores 2 --total-executor-cores 2 `
  --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 `
  /app/ingestion/kafka_to_hdfs.py --once
```

Validation du lot initial :

```powershell
docker exec bigdata-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --deploy-mode client `
  --driver-memory 768m --executor-memory 512m `
  --executor-cores 2 --total-executor-cores 2 `
  --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  /app/tests/test_ingestion.py
```

Le test attend exactement 1 000 avis : ne pas relancer le producteur sur le même CSV avant cette validation. Conserver les checkpoints et volumes. `docker compose stop` arrête les services sans supprimer les données ; éviter `docker compose down -v`.

Interfaces locales : [HDFS](http://localhost:9870), [Spark Master](http://localhost:8080), [Spark Worker](http://localhost:8081), [HiveServer2 UI](http://localhost:10002).

### 9. Difficultés, solutions et limites

| Difficulté | Solution appliquée |
|---|---|
| URI Hive invalide à cause du nom de réseau contenant un underscore | Nom explicite `bigdata-network` |
| Accès refusé à l'API de notification Metastore | Adaptation de `hive.metastore.event.db.notification.api.auth` pour le laboratoire |
| Connexion Python à Kafka via localhost | Adresse explicite `127.0.0.1:9092` |
| Ressources matérielles limitées | Cluster mono-nœud et tailles mémoire contrôlées |

L'environnement est académique : authentification et permissions simplifiées, secrets de démonstration, réplication unique. Une mise en production nécessiterait notamment TLS, contrôle d'accès, gestion externe des secrets, réplication et supervision. La reprise après panne n'a pas encore fait l'objet d'un test dédié ; la présence du checkpoint ne suffit pas à prouver ce scénario.

Documentation complémentaire : [Data Engineering](docs/data-engineering.md).

## Partie II — NLP et Machine Learning

**À compléter après validation de la deuxième contribution.**

Périmètre prévu : nettoyage, séparation entraînement/test, exclusion des avis de démonstration, tokenisation, TF-IDF, classification des sentiments, évaluation par classe, LDA et sauvegarde des modèles dans HDFS. Les résultats et captures seront ajoutés après exécution.

## Partie III — Streaming Analytics et visualisation

**À compléter après validation de la troisième contribution.**

Périmètre prévu : chargement des modèles, prédictions sur le flux Kafka, agrégations par produit/jour/thème, exposition Hive et tableau de bord Zeppelin. Les résultats et captures seront ajoutés après exécution.

## Organisation Git

Le dépôt distingue `main` (version finale), `develop` (intégration) et trois branches fonctionnelles. La contribution Data Engineering a été intégrée dans `develop` au commit `7638a0f` après validation des tests et documentation. Les contributions suivantes seront intégrées après leurs propres validations.

![Historique Git : intégration de la première contribution dans develop.](docs/screenshots/data-engineering/18-git-integration.png)

*Historique Git : intégration de la première contribution dans develop.*

## Références

- [Apache Hadoop](https://hadoop.apache.org/docs/r3.4.1/)
- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming](https://spark.apache.org/docs/3.5.5/structured-streaming-programming-guide.html)
- [Apache Hive](https://hive.apache.org/)
- [Amazon Fine Food Reviews](https://www.kaggle.com/datasets/snap/amazon-fine-food-reviews)
