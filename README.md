# Pipeline AIS NOAA 2025 — Tanger Med

Preuve de concept qui ingère les fichiers journaliers AIS 2025 de NOAA MarineCadastre, conserve le brut et les données analytiques dans SeaweedFS, calcule des indicateurs avec DuckDB, puis expose les résultats depuis PostgreSQL via FastAPI et NGINX. Les données couvrent les eaux américaines : la source peut être remplacée pour une mise en service à Tanger Med.

## Démarrage

1. Copier `.env.example` vers `.env` et ajuster les dates et le mot de passe PostgreSQL. Si les identifiants S3 changent, les modifier aussi dans `infra/seaweed/s3.json`.
2. Démarrer la stack :

   ```sh
   docker compose up --build
   ```

Compose démarre SeaweedFS, PostgreSQL, le conteneur de pipeline, l'API, Streamlit et NGINX. L'ingestion peut durer selon le nombre de jours sélectionnés et la taille des fichiers (environ 190 Mo par jour). Pour tester une seule journée, garder `AIS_START_DATE` et `AIS_END_DATE` à `2025-01-01`.

L'entrée unique est `http://localhost:8080` (dashboard) ; l'API est disponible sous `/api`, par exemple `http://localhost:8080/api/stats`, et la documentation interactive sous `/api/docs`. SeaweedFS et PostgreSQL ne publient pas de port sur l'hôte.

## Étapes du pipeline

- `ais-pipeline ingest` télécharge en streaming, reprend les erreurs temporaires, calcule SHA-256 et écrit un manifest Bronze avec la date source.
- Le contrôle vérifie les 17 colonnes NOAA et produit un profil par fichier.
- DuckDB vérifie MMSI, coordonnées, vitesse et horodatage. Les rejets sont conservés dans `quarantine/` avec leur motif ; Silver est écrit en Parquet par date et filtré sur les catégories de navires utiles.
- Les KPI lisent Silver et écrivent les dimensions, positions, agrégats journaliers, rapports de qualité et exécutions dans PostgreSQL.

Le temps est calculé entre deux positions successives d'un navire. Les intervalles dépassant 30 minutes et les sauts de distance supérieurs à 100 km sont exclus. Un statut AIS 5 ou une vitesse inférieure à 0,5 nœud classe l'intervalle à quai ; le statut 1 désigne le mouillage ; sinon il est en mouvement. Le pourcentage valide mesure les lignes conformes aux règles de validation avant filtrage métier.

## API

- `GET /api/health` : état de l'API.
- `GET /api/vessels?limit=100&offset=0` : navires connus.
- `GET /api/vessels/{mmsi}/positions?limit=1000` : dernières positions.
- `GET /api/stats` : résumé et top 5 des distances.
- `GET /api/stats/vessels` : agrégats par navire.

## Développement et CI

La CI GitHub Actions installe le package, exécute Ruff et pytest, valide Compose, construit toutes les images et démarre les services sans exécuter le téléchargement NOAA (qui peut faire plusieurs centaines de Mo). Elle vérifie ensuite `/api/health` via NGINX et arrête les conteneurs.

En local, `ais-pipeline ingest --start 2025-01-01 --end 2025-01-01` lance les mêmes étapes ; sans Docker, définir `AIS_LAKE_URI=data/lake` et `AIS_POSTGRES_DSN` dans `.env`.
