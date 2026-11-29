# Pedali.ma : plateforme Big Data (Spark, Kafka, MinIO)

Projet Écosystème Big Data 2 (EMSI, 5e année, 2026-2027).
**Jalon 1 : Parties 1, 2 et 3 (traitement batch).** Les Parties 4 à 6 (streaming, GraphX, GraphFrames) sont prévues au jalon 2.

## Architecture

```
producer.py -> trips_history.jsonl -> MinIO (lake/bronze) -> Spark (RDD, DataFrames, SQL) -> MinIO (lake/silver)
                                      Kafka (topic trips) : déployé, utilisé au jalon 2
```

| Service | Image | Rôle | Ports |
|---|---|---|---|
| kafka | apache/kafka:3.8.0 (KRaft) | Bus de messages | 29092 |
| minio | cgr.dev/chainguard/minio | Stockage objet S3 (Bronze/Silver/Gold) | 9000 (API), 9001 (console) |
| spark-master | apache/spark:3.5.3-python3 | Cluster Manager standalone | 8080 (UI), 7077 |
| spark-worker-1 / 2 | apache/spark:3.5.3-python3 | Workers (2 cœurs, 2 Go chacun) | |
| jupyter | build local (`jupyter/Dockerfile`) | Driver PySpark + JupyterLab | 8888, 4040 (Spark UI) |

## Versions

- Apache Spark / PySpark **3.5.3** (Python 3.8 dans l'image)
- Hadoop AWS **3.3.4** et AWS SDK bundle **1.12.262** (accès S3A à MinIO, chargés via `spark.jars.packages`)
- Kafka 3.8.0, Docker Compose v2

## Lancement

```bash
docker compose up -d --build
docker compose ps                       # 6 conteneurs "running"
```

- Spark Master : http://localhost:8080 (2 Workers ALIVE)
- Console MinIO : http://localhost:9001 (`minioadmin` / `minioadmin`)
- JupyterLab : http://localhost:8888 (sans mot de passe)

Créer le bucket `lake` dans la console MinIO, puis le topic Kafka (une seule ligne sous Windows CMD) :

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic trips --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
```

## Données

`producer.py` n'ayant pas été fourni, `data/producer.py` est un **générateur de remplacement** (5 % d'événements en retard, 2 % de doublons, flux pendulaires, station qui se vide, boucle touristique à Marrakech, véhicule en panne).

```bash
docker exec -w /home/spark/data jupyter python3 producer.py --mode file --n 50000
```

`data/stations.json` contient 400 stations (JSON Lines). `trips_history.jsonl` n'est pas versionné : il se régénère avec la commande ci-dessus (graine fixe, résultat identique). Le fichier est envoyé dans `lake/bronze/history/` depuis le notebook 2 (copie via l'API Hadoop FileSystem, la console MinIO refusant l'upload).

## Notebooks

| Notebook | Contenu |
|---|---|
| `notebooks/01_partie1.ipynb` | SparkSession sur le Master, version, master, appName, parallélisme |
| `notebooks/02_partie2.ipynb` | RDD : CA par ville, durée moyenne, top 5 stations, lineage |
| `notebooks/03_partie3.ipynb` | DataFrames et SQL, jointure stations, UDF contre `when/otherwise`, Parquet Silver, `explain(True)` |

Exécuter un seul notebook à la fois (un SparkContext actif occupe les cœurs du cluster).

## Notes d'environnement

- Le Driver s'annonce avec `spark.driver.host=jupyter` pour être joignable par les Executors.
- Première session : téléchargement d'environ 270 Mo de JARs (ensuite en cache dans le conteneur).
- Les images `minio/minio` (Docker Hub) et `quay.io/minio/minio` n'étant plus accessibles, l'image Chainguard est utilisée.

## Structure du dépôt

```
docker-compose.yml
jupyter/Dockerfile
notebooks/   (01, 02, 03)
data/        (producer.py, stations.json)
captures/    (preuves du rapport)
```
