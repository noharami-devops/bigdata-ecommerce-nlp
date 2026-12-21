\# Data Engineering — Infrastructure et ingestion



\## 1. Objectif



Mettre en place une architecture Big Data permettant de collecter, transporter, traiter et stocker les avis clients Amazon en préparation de leur analyse NLP.



\## 2. Technologies utilisées



| Technologie | Version | Rôle |

|---|---|---|

| Docker Compose | 5.6.0 | Orchestration des conteneurs |

| Hadoop | 3.4.1 | Stockage HDFS |

| Apache Kafka | 3.9.1 | Transport des événements |

| Apache Spark | 3.5.5 | Traitement distribué |

| Apache Hive | 3.1.3 | Analyse SQL |

| PostgreSQL | 15 | Stockage des métadonnées Hive |

| Python | 3.11.9 | Producteur Kafka |

| Kafka-Python | 2.2.15 | Communication Python-Kafka |



\## 3. Dataset



Amazon Fine Food Reviews, disponible sur Kaggle.



\- Nombre d'avis : 568 454

\- Nombre de colonnes : 10

\- Taille : 300 904 694 octets

\- Format initial : CSV

\- Format des événements Kafka : JSON

\- Format de stockage du flux : Parquet avec compression Snappy



\## 4. Architecture d'ingestion



Reviews.csv → Producteur Python → Kafka → Spark Structured Streaming → HDFS.



Le dataset historique complet est également importé directement dans HDFS pour permettre l'entraînement des modèles NLP en mode batch.



\## 5. Configuration Kafka



\- Topic : ecommerce.reviews

\- Nombre de partitions : 3

\- Facteur de réplication : 1

\- Mode : KRaft

\- Clé de partitionnement : product\_id

\- Adresse externe : 127.0.0.1:9092

\- Adresse interne : kafka:29092



\## 6. Organisation HDFS



| Répertoire | Utilisation |

|---|---|

| /ecommerce/raw/historical | Dataset historique |

| /ecommerce/raw/reviews | Avis consommés depuis Kafka |

| /ecommerce/processed | Données préparées |

| /ecommerce/models | Modèles Machine Learning |

| /ecommerce/analytics | Résultats analytiques |

| /ecommerce/checkpoints | Suivi des traitements streaming |

| /ecommerce/warehouse | Entrepôt Hive |



\## 7. Résultats des tests



\- 1 000 avis publiés dans Kafka.

\- 1 000 avis consommés par Spark.

\- 1 000 avis uniques archivés dans HDFS.

\- 207 produits distincts.

\- Aucun avis invalide.

\- Aucun doublon d'identifiant.

\- Trois fichiers Parquet générés.

\- Débit du producteur : 23,26 avis/s.

\- Débit du micro-batch Spark : 113,64 avis/s.

\- Dataset historique HDFS : HEALTHY.

\- Aucun bloc manquant ou corrompu.



\## 8. Difficultés rencontrées et solutions



\### Configuration Hive



Le nom du réseau Docker généré automatiquement contenait un caractère incompatible avec la résolution des URI Hive Metastore.



Solution : définir explicitement le nom bigdata-network.



\### Autorisation Hive Metastore



HiveServer2 ne pouvait pas accéder à l'API de notification du Metastore.



Solution : adapter la configuration des autorisations dans l'environnement local de démonstration.



\### Connexion Python-Kafka



Le producteur Python ne parvenait pas à se connecter avec localhost:9092.



Solution : utiliser explicitement 127.0.0.1:9092.



\## 9. Fiabilité et limites



Le checkpoint Spark conserve les offsets et permet la reprise du traitement.



Les identifiants des avis permettent de détecter les doublons.



Le cluster utilise un seul DataNode et un seul broker Kafka afin de respecter les contraintes matérielles de la machine. Cette configuration ne garantit pas la haute disponibilité.



\## 10. Conclusion



L'infrastructure et la chaîne d'ingestion sont opérationnelles. Les données historiques sont disponibles pour l'entraînement des modèles NLP, et les événements Kafka pourront être utilisés pour la classification des sentiments et l'analyse thématique en streaming.

