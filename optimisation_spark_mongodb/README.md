# Optimisation des traitements analytiques sur MongoDB avec Apache Spark

Code de la partie pratique du projet INF7225.

## Contenu du dossier

| Fichier | Rôle |
| --- | --- |
| `docker-compose.yml`, `Dockerfile` | Lancent MongoDB et un conteneur Spark (annexe A) |
| `config.py` | Connexion à MongoDB et création de la session Spark |
| `charger_donnees.py` | Télécharge, nettoie et charge les trajets dans MongoDB (annexe B) |
| `requetes.py` | Les six requêtes S1, S2, S3, C1, C2, C3 (annexe C) |
| `banc_mesure.py` | Mesure chaque technique et écrit `resultats/resultats.csv` (annexe D) |
| `graphiques.py` | Produit les médianes et un graphique par technique (partie 5) |

## Prérequis

1. Docker Desktop avec WSL 2, et au moins 6 Go de mémoire alloués à Docker.
2. Environ 15 Go d'espace disque libre.
3. Une connexion Internet au premier lancement (images Docker, connecteur MongoDB, données de la NYC TLC).

## Étapes

1. Démarrer les conteneurs (la première fois prend quelques minutes) :

   ```
   docker compose up -d --build
   ```

2. Charger les données (une seule fois, de 10 à 30 minutes selon le poste) :

   ```
   docker compose exec spark python charger_donnees.py
   ```

   Avec 8 Go de mémoire vive, garder un seul mois dans la liste `MOIS` du script.

3. Lancer les mesures, une technique à la fois de préférence :

   ```
   docker compose exec spark python banc_mesure.py a
   docker compose exec spark python banc_mesure.py b
   ```

   Et ainsi de suite jusqu'à `f`. Chaque lancement ajoute ses lignes au fichier de résultats.
   Pendant une mesure, l'interface Spark UI est visible à l'adresse http://localhost:4040.

4. Produire les tableaux et les graphiques :

   ```
   docker compose exec spark python graphiques.py
   ```

   Les graphiques sont dans le dossier `resultats`.

5. Arrêter les conteneurs à la fin :

   ```
   docker compose down
   ```

## Techniques mesurées

| Lettre | Technique | Requêtes |
| --- | --- | --- |
| a | Transfert des filtres vers MongoDB (pushdown) | S1, S2 |
| b | Index MongoDB | S1 |
| c | Partitionneur du connecteur | S3, C1 |
| d | Mise en cache | C3 |
| e | Réduction du shuffle | C1, C2 |
| f | Optimisation de l'écriture | C3 |

La variante marquée « référence » de chaque technique correspond à la configuration par défaut.
