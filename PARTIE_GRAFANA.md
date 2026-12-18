# Partie Grafana — congestion routière

Grafana ne lit pas les tables Hudi sur MinIO directement. Cette partie
ajoute donc le pont manquant à la fin de la chaîne de l'équipe :

```text
Gold congestion + prévisions +5 min (Hudi / MinIO)
    -> exporter (lakehouse/export_grafana.py, toutes les 30 s)
    -> PostgreSQL (tables gold_congestion, previsions_5min)
    -> Grafana (dashboard provisionné depuis grafana/dashboards/)
```

## Fichiers ajoutés ou modifiés

| Fichier | Rôle |
|---|---|
| `lakehouse/export_grafana.py` | Lit Gold et les prévisions Hudi, les écrit en upsert dans PostgreSQL |
| `docker-compose.yml` | Ajoute les services `postgres`, `grafana` et `exporter` |
| `grafana/provisioning/datasources/postgres.yml` | Déclare la source PostgreSQL dans Grafana |
| `grafana/provisioning/dashboards/dashboards.yml` | Dit à Grafana où chercher les dashboards |
| `grafana/dashboards/congestion.json` | Le dashboard : KPI, vitesse par tronçon, réel vs prévu, tableau des tronçons |

## Lancer

```powershell
docker compose up -d postgres grafana exporter
docker compose logs -f exporter
```

Pas de `--build` : l'exporteur réutilise l'image lakehouse déjà
construite, avec le code monté en volume et `psycopg2-binary` installé
au démarrage (petit téléchargement). Avant la Pull Request, déplacer
`psycopg2-binary` dans la ligne `pip install` de `lakehouse/Dockerfile`
pour un démarrage propre chez toute l'équipe.

Puis ouvrir <http://localhost:3000> (login `admin`, mot de passe local
de démo `trafic-local-06`). Le dashboard « Congestion routière — Gold +
prévisions » est déjà là, avec rafraîchissement toutes les 30 secondes
et un filtre par tronçon. Seuils de l'équipe : rouge sous 30 km/h,
orange de 30 à 55, vert à partir de 55.

## Notes

- Pas de carte géographique pour l'instant : les données n'ont pas de
  latitude/longitude. Il faudrait un fichier de métadonnées des
  capteurs (par exemple `vds_config.xml` côté PeMS) pour un panneau
  Geomap.
- Les requêtes du dashboard regardent les 3 dernières heures **de
  données** (par rapport à la fenêtre la plus récente), pas l'heure du
  PC : les données rejouées ou simulées peuvent porter d'autres dates.
- Mots de passe : valeurs locales de démonstration uniquement, comme
  celles de MinIO déjà dans le projet. Ne pas utiliser en production.
