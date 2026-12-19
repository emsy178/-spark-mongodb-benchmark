# Spark + MongoDB — banc expérimental
Prérequis : Docker Desktop avec Compose v2, accès Internet (images, Maven, données TLC), espace disque suffisant (prévoir plusieurs dizaines de Go). Configuration initiale : Spark 3.5.3, MongoDB 7.0, connecteur 10.4.0, Java 17, Python 3.11. Allouer idéalement au moins 8 Go à Docker ; adapter les ressources avant les mesures.

Depuis ce dossier :
```sh
docker compose up -d --build
docker compose exec spark spark-submit --properties-file config/spark-defaults.conf scripts/smoke.py
docker compose exec spark python scripts/download.py
docker compose exec spark python scripts/import_data.py
```
Le premier spark-submit télécharge le connecteur Maven. L'import peut prendre du temps. Ne pas lancer deux benchmarks simultanément. Spark UI : http://localhost:4040 pendant une exécution. Les événements sont conservés dans results/events. MongoDB est accessible localement seulement ; ne pas exposer ce laboratoire sans authentification.

Les dossiers src/queries, src/optimizations et src/metrics sont réservés à votre implémentation. Voir docs/protocole.md. Arrêt : `docker compose down` (ne pas ajouter -v sauf si vous voulez effacer les données). Git : partager ce dossier, pas les fichiers de données. La configuration n'a pas été exécutée dans Docker lors de sa création ; commencer par le smoke test.
