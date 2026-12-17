# Partie 3 · Structured Streaming et prévision MLlib

## Lancer la démonstration

Dans PowerShell, ouvrir le dossier qui contient docker-compose.yml. Démarrer Docker Desktop en mode Linux. Les autres projets utilisant déjà les ports 9092, 9000 ou 9001 doivent être arrêtés ou utiliser des ports différents.

~~~powershell
docker compose up -d --build
docker compose ps
docker compose logs -f lakehouse
~~~

Au premier démarrage, le service lakehouse entraîne le modèle sur le CSV fourni. Attendre le message « prévisions à +5 min », puis quitter le suivi des journaux avec Ctrl+C. Le producteur par défaut envoie des capteurs simulés. La commande suivante lit les résultats depuis MinIO.

~~~powershell
docker compose exec lakehouse python -m lakehouse.preview
~~~

Pour injecter aussi les données du groupe depuis le dossier data local, utiliser les commandes suivantes. Le montage en lecture seule évite de copier les gros fichiers dans les images.

~~~powershell
docker compose run --rm --no-deps -v "./data:/samples:ro" producer python sources_to_kafka.py --mode matrix --source metr_la --file /samples/METR-LA.csv --limit 12
docker compose run --rm --no-deps -v "./data:/samples:ro" producer python sources_to_kafka.py --mode pems --file /samples/pems_test.csv --limit 20
~~~

Les douze lignes METR-LA proviennent du début du fichier, donc de la période d’apprentissage. Elles servent à vérifier le transport uniquement. La prévisualisation globale privilégie les dates les plus récentes. Pour isoler une source, filtrer la table par source dans Spark.

## Ce qui se passe à chaque micro-lot

1. Le flux Structured Streaming existant lit le topic trafic. Son checkpoint conserve les offsets Kafka. Chaque déclenchement, prévu toutes les 30 secondes, exécute process dans lakehouse/pipeline.py.
2. Bronze garde le message et Silver conserve la mesure dédoublonnée. Les producteurs METR-LA et PeMS utilisent désormais le capteur comme clé Kafka pour stabiliser la partition.
3. La table Gold de la partie 2 reste à une minute. Dans lakehouse/forecast.py, affected_windows repère les périodes modifiées. La jointure left_semi sélectionne toutes les observations Silver correspondantes. La fonction windows applique F.window sur event_time en UTC et calcule avg(speed_kmh) par source et tronçon. Chaque mesure compte autant. Un relevé à 10 h 05 appartient à la nouvelle fenêtre.
4. Pour 20 puis 40 km/h à 10 h 00 et 10 h 04, on obtient 30 km/h sur [10 h 00, 10 h 05[. Le modèle estime la moyenne de [10 h 05, 10 h 10[. Il ne prédit pas le nombre de véhicules. METR-LA fournit surtout des vitesses.
5. Tant qu’une fenêtre se remplit, la prévision est provisoire. Une correction tardive réécrit la même clé Hudi. Aucun watermark global ne mélange l’horloge des archives de 2012 avec le flux actuel. Le choix de relire Silver privilégie la simplicité et peut coûter cher sur un historique volumineux.

## Apprentissage et évaluation

Le script python -m lakehouse.prepare_history recrée data/ml_history.csv depuis data/METR-LA.csv. L’extrait contient les 20 premiers capteurs du 1er au 17 mars 2012, soit 93 937 mesures. Comme le producteur, il convertit les mph en km/h avec le facteur 1,60934 et interprète les dates sans fuseau en UTC. Pour cet apprentissage, les zéros sont traités comme absences et les valeurs hors plage sont exclues. Cela peut sous-représenter des arrêts réels. Le flux Silver conserve les zéros valides.

La fonction lead cherche la prochaine vitesse du même tronçon. Seuls les couples espacés de cinq minutes exactement sont retenus. Le vecteur contient la vitesse actuelle, le sinus et le cosinus de l’heure quotidienne ainsi qu’un indicateur de week-end. La cible apprise est la variation de vitesse. La vitesse prévue est la somme de la vitesse actuelle et de la variation prédite, bornée entre 0 et 300 km/h.

| Période UTC | Usage | Résultat |
|---|---|---|
| 1 au 11 mars | Apprentissage sur 59 140 paires | Aucune cible du 12 mars |
| 12 au 14 mars | Comparaison sur 17 031 paires | MAE forêt aléatoire 4,59, référence 4,44, GBT 4,32 km/h |
| 15 au 17 mars | Test final sur 17 171 paires | Résultats ci-dessous |

| Test final | MAE en km/h | RMSE en km/h |
|---|---:|---:|
| Dernière vitesse observée | 4,376 | 6,781 |
| MLlib GBTRegressor, 14 itérations, profondeur 5 | 4,306 | 6,631 |

La MAE mesure l’écart absolu moyen. La RMSE pénalise plus fortement les grandes erreurs. Le gain en MAE est de 1,61 % environ. Ces chiffres décrivent ces capteurs METR-LA et ces dates uniquement. Le modèle peut s’appliquer aux capteurs simulés et PeMS grâce aux champs communs, mais sa précision sur ces sources reste à mesurer. Les fenêtres incomplètes du direct peuvent aussi dégrader la précision.

## Contrat pour la suite du groupe

- Le modèle Spark est enregistré dans s3a://trafic/models/vitesse_5min et les scores JSON dans s3a://trafic/metrics/vitesse_5min. La version déjà entraînée est rechargée au démarrage.
- La table Hudi s3a://trafic/gold/previsions_5min est partitionnée par day_utc. Sa clé combine source, segment_id et window_start. Le champ batch_id départage les versions. Une correction remplaçant la source ou le tronçon d’un capteur nécessiterait une suppression de l’ancienne clé. Le scénario suppose une affectation stable et des identifiants de capteurs distincts entre sources dans Silver.
- Pour le tableau de bord, tracer mean_speed_kmh à window_start et forecast_speed_kmh à target_start. forecast_level applique les seuils Gold du groupe, sous 30 CONGESTIONNE, de 30 à moins de 55 MODERE, dès 55 FLUIDE. measurement_count et last_event_time indiquent la couverture. in_training_period signale les fenêtres antérieures à la coupure d’apprentissage.
- Pour réentraîner manuellement sur le CSV fourni, arrêter le service lakehouse, exécuter docker compose run --rm --no-deps lakehouse python -m lakehouse.forecast puis docker compose start lakehouse. Un nouveau jeu d’apprentissage demande d’adapter les dates et VERSION. Les prévisions historiques ne sont pas recalculées automatiquement.
- Pour revenir au comportement initial, définir ENABLE_FORECAST=0 dans .env et recréer le service lakehouse.

## Tests et fichiers à partager

~~~powershell
docker compose run --rm --no-deps -e EXPORT_EXAMPLES=1 lakehouse python -m lakehouse.test_forecast
docker compose run --rm --no-deps lakehouse python -m lakehouse.test_pipeline
docker compose down
~~~

Le premier test Spark vérifie les limites de fenêtres, les sources, les trous temporels, la relecture des mesures et la prédiction. Le second utilise Hudi sur un dossier temporaire avec un doublon, une erreur et une correction tardive rejouée. Les volumes du projet sont conservés par docker compose down.

La validation locale a porté sur Spark 3.5.5 et les transformations MLlib. La démonstration Docker a confirmé les messages Kafka, les écritures Bronze, Silver et Gold et la lecture des prévisions dans MinIO sur le flux simulé. Le fichier exemples_previsions.csv contient des sorties locales réelles. Pour les régénérer de façon persistante, exécuter le premier test avec un montage du dossier courant vers /app.

Dans le dépôt du groupe, intégrer les fichiers de la petite archive à la racine en vérifiant les différences si les collègues ont avancé. data/ml_history.csv est explicitement autorisé par .gitignore. Les gros fichiers sources restent dans le ZIP complet.
