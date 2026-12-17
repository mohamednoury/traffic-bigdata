# ISSE-06 · Supervision du trafic routier

Parties 1 à 3 · Ingestion, Lakehouse Hudi, Structured Streaming et MLlib.

[Guide de la partie 3, résultats et démonstration](PARTIE_3.md)

Le dossier inclut le producteur original du dépôt
[mohamednoury/traffic-bigdata](https://github.com/mohamednoury/traffic-bigdata), version 9819ec7.

## Lancer sous Windows

Ouvrir Docker Desktop en mode conteneurs Linux. Extraire le ZIP et ouvrir PowerShell dans le dossier contenant docker-compose.yml. Prévoir Internet pour la première construction.

```powershell
docker compose up -d --build
docker compose logs -f lakehouse
```

Après « Lot 0 enregistré », quitter les logs avec Ctrl+C puis afficher les résultats.

```powershell
docker compose exec lakehouse python -m lakehouse.preview
```

Le producteur démarre automatiquement. Aucun environnement Python Windows à activer.
Ouvrir [MinIO](http://localhost:9001) avec le compte local `trafic` et le mot de passe
`trafic-local-06`. Le bucket `trafic` contient les fichiers. Utiliser la commande de
prévisualisation pour lire la dernière version des lignes Hudi.

Arrêter avec `docker compose down`. Relancer avec `docker compose up -d`.
Conserver ensemble les volumes Kafka et MinIO pour que les offsets correspondent au checkpoint.
Les identifiants par défaut sont réservés à la démonstration locale.

## Contrôler la partie 2

```powershell
docker compose run --rm --no-deps lakehouse python -m lakehouse.test_pipeline
```

Le test isolé utilise le CSV du dépôt et un stockage temporaire. Il ajoute un doublon,
un JSON invalide puis une correction rejouée. Résultat attendu après correction et rejeu
des mêmes données, 360 mesures Silver et 30 fenêtres Gold.

## Organisation

| Fichier ou dossier | Fonction |
|---|---|
| lakehouse/init_services.py | Création du bucket MinIO et du topic Kafka trafic |
| lakehouse/pipeline.py | Lecture continue, archivage Bronze, rejets et orchestration des écritures |
| lakehouse/transform.py | Validation, dédoublonnage et agrégation |
| lakehouse/storage.py | Configuration Spark, MinIO et upserts Hudi |
| lakehouse/preview.py | Consultation SQL de Gold |
| lakehouse/test_pipeline.py | Test local Spark et Hudi |

## Contrat pour le groupe

- **Bronze** · `s3a://trafic/bronze/trafic` conserve les octets Kafka dans la colonne value des fichiers Parquet avec clé, date, partition et offset. Le lot est réécrit à l'identique en cas de reprise. Les messages invalides restent en Bronze et sont copiés dans `rejets` avec le motif.
- **Silver** · `s3a://trafic/silver/mesures` est une table Hudi Copy-on-Write partitionnée par sensor_id. La clé associe capteur et instant UTC à la microseconde. Une correction conserve le même capteur et le même tronçon. La vitesse acceptée va de 0 à 300 km/h, le comptage est positif ou nul et l'occupation va de 0 à 1.
- **Gold** · `s3a://trafic/gold/congestion` est une table Hudi par jour UTC. Chaque ligne correspond à un tronçon et une minute, début inclus et fin exclue. Chaque mesure a le même poids. Le niveau est CONGESTIONNE sous 30 km/h, MODERE de 30 à moins de 55 et FLUIDE dès 55. Le cumul vehicle_observations peut compter plusieurs fois le même véhicule.
- **Reprise** · Un seul processus écrit les trois tables. Toutes les 30 secondes, il recalcule les minutes concernées à partir du snapshot Silver. La lecture de Silver peut parcourir tout l'historique, ce qui convient au jeu de démonstration. Le checkpoint est dans `s3a://trafic/checkpoints/trafic`.
- **Intégration** · Depuis la même image, utiliser `spark.read.format("hudi").load(GOLD)` avec la session de storage.py. Le broker est accessible sur kafka:29092 dans Compose et localhost:9092 depuis Windows. Airflow et Grafana relèvent des parties suivantes.


## Intégration de la partie 3

Le modèle est entraîné automatiquement au premier lancement avant la lecture Kafka. La première exécution peut donc être plus longue. Les commandes de démarrage restent les mêmes. Voir PARTIE_3.md pour les fichiers à intégrer, les tests et le détail de la nouvelle table.

## Ajouter au dépôt commun

Dans le clone du groupe, copier uniquement le dossier lakehouse, docker-compose.yml,
.dockerignore et README.md. Si ces fichiers ont changé depuis la version 9819ec7,
fusionner les changements. Pour enregistrer sa contribution avec son propre compte Git :

```powershell
git switch -c partie-2-lakehouse
git add lakehouse docker-compose.yml .dockerignore README.md
git commit -m "Ajout des couches Bronze MinIO, Silver et Gold Hudi"
git push -u origin partie-2-lakehouse
```
