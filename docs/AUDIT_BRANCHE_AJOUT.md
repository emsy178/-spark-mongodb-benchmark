# Audit de la branche `ajout-optimisation-spark-mongodb`

**Date de l'audit :** 2026-12-20
**Auteur du travail audité :** Mohamed Guindo (`guindomohamed13@gmail.com`)
**Branche distante :** `origin/ajout-optimisation-spark-mongodb` (unique branche dont le nom commence par `Ajout`)
**Branche de référence :** `master` (le dépôt ne possède pas de branche `main`)
**Point de divergence (merge-base) :** `f68da21` — commit initial du dépôt, identique à `master`
**Méthode :** lecture statique du code, de l'historique Git et des métadonnées MongoDB. Aucun code n'a été modifié, aucun benchmark n'a été relancé, aucune donnée MongoDB n'a été modifiée, aucune branche n'a été fusionnée, aucun push n'a été effectué.

---

## 1. Résumé exécutif

Le collaborateur a livré une implémentation **complète en code** des 6 requêtes et des 6 techniques d'optimisation prévues au protocole, mais **aucune preuve d'exécution n'a été trouvée** : ni fichier de résultats, ni graphique, ni journal Spark, ni base MongoDB `taxis` peuplée dans l'instance partagée. Le travail est donc au stade « implémenté, non exécuté/non mesuré » pour l'ensemble des techniques.

Par ailleurs, l'implémentation a été faite dans un **sous-dossier autonome et parallèle** (`optimisation_spark_mongodb/`) avec sa propre infrastructure Docker, son propre schéma de données (en français, converti en km) et des noms de base/collection différents (`taxis.trajets` au lieu de `taxi.trips`), plutôt que dans l'arborescence prévue par le dépôt (`src/queries`, `src/optimizations`, `src/metrics`, `scripts/`). Les fichiers d'origine du dépôt (`README.md`, `compose.yaml`, `config/spark-defaults.conf`, `scripts/*`, `src/*`) n'ont ni été modifiés ni supprimés.

---

## 2. Analyse Git

### 2.1 État du dépôt local avant intervention
- `git status` initial : branche `master`, synchronisée avec `origin/master`, working tree propre. Aucune modification non commitée à préserver.

### 2.2 Récupération et identification de la branche
- `git fetch --all --prune` → une seule nouvelle branche distante détectée : `origin/ajout-optimisation-spark-mongodb`.
- `git branch -a` après fetch confirme qu'il s'agit de l'unique branche dont le nom commence par « Ajout » (en minuscules dans le nom réel du dépôt : `ajout-...`).
- Checkout effectué via une branche locale de suivi dédiée (`git checkout -b ajout-optimisation-spark-mongodb --track origin/ajout-optimisation-spark-mongodb`), sans toucher à `master`. Après analyse, retour sur `master` (`git checkout master`) ; `master` n'a reçu aucune modification.

### 2.3 Commits de la branche (2 commits, tous deux de Mohamed Guindo, 2026-12-19)

| Commit | Date | Message | Contenu |
|---|---|---|---|
| `5491770` | 2026-12-19 21:22:42 -0500 | « Ajout du banc de mesure Spark et MongoDB dans optimisation_spark_mongodb » | Ajoute 12 fichiers (544 insertions), dont 4 fichiers de configuration IDE (`.idea/...`) |
| `de774ef` | 2026-12-19 22:02:03 -0500 | « Retire les fichiers de l'IDE et ajoute un .gitignore » | Supprime les 4 fichiers `.idea/...` et ajoute `optimisation_spark_mongodb/.gitignore` |

Les deux commits sont ~40 minutes d'écart, ce qui suggère un correctif rapide après un premier commit incluant par erreur des fichiers d'environnement de développement (PyCharm). Bonne pratique appliquée a posteriori.

### 2.4 Comparaison avec `master` (`git diff master...ajout-optimisation-spark-mongodb --stat`)

9 fichiers ajoutés, **0 fichier modifié, 0 fichier supprimé** par rapport à `master` :

```
optimisation_spark_mongodb/.gitignore         |   3 +
optimisation_spark_mongodb/Dockerfile         |  10 ++
optimisation_spark_mongodb/README.md          |  73 +++++++++++
optimisation_spark_mongodb/banc_mesure.py     | 176 ++++++++++++++++++++++++++
optimisation_spark_mongodb/charger_donnees.py |  66 ++++++++++
optimisation_spark_mongodb/config.py          |  36 ++++++
optimisation_spark_mongodb/docker-compose.yml |  23 ++++
optimisation_spark_mongodb/graphiques.py      |  30 +++++
optimisation_spark_mongodb/requetes.py        |  97 ++++++++++++++
9 files changed, 514 insertions(+)
```

**Constat important :** l'intégralité du travail vit dans un nouveau sous-dossier isolé `optimisation_spark_mongodb/`, parallèle à la structure existante (`src/queries/`, `src/optimizations/`, `src/metrics/`, `scripts/`, `config/spark-defaults.conf`, `compose.yaml` racine). Aucun fichier de `src/`, `scripts/`, `config/`, `docs/`, ni la racine `README.md`/`compose.yaml`/`Dockerfile` n'a été touché. Il n'y a donc pas de conflit de fusion technique, mais il y a une **duplication complète de l'infrastructure** (deuxième `Dockerfile`, deuxième `docker-compose.yml`, deuxième pipeline de chargement) plutôt qu'une intégration dans le squelette commun prévu par `docs/protocole.md` et `README.md` racine.

---

## 3. Environnement technique

Comparaison entre la configuration de référence du dépôt (`master`) et celle introduite par la branche :

| Paramètre | `master` (référence commune) | Branche `ajout-...` | Écart |
|---|---|---|---|
| Image MongoDB | `mongo:7.0` (`compose.yaml:3`) | `mongo:7` (`optimisation_spark_mongodb/docker-compose.yml:4`) | Tag flottant au lieu d'un tag figé — reproductibilité réduite |
| Port MongoDB exposé | `127.0.0.1:27017:27017` (`compose.yaml:7`, loopback uniquement) | `"27018:27017"` (`optimisation_spark_mongodb/docker-compose.yml:6`, **sans restriction d'interface**) | Port différent (27018) et liaison non limitée à `127.0.0.1` → écoute potentielle sur toutes les interfaces, contrairement à l'avertissement du `README.md` racine (« ne pas exposer ce laboratoire sans authentification ») |
| Port Spark UI | `127.0.0.1:4040:4040` (`compose.yaml:20`) | `"4040:4040"` (`optimisation_spark_mongodb/docker-compose.yml:15`, sans restriction d'interface) | Même remarque que ci-dessus |
| Healthcheck Mongo / `depends_on` | `service_healthy` avec `healthcheck` mongosh (`compose.yaml:8-12,21-23`) | `depends_on: - mongo` simple, **aucun `healthcheck`** (`optimisation_spark_mongodb/docker-compose.yml:18-19`) | Risque de condition de course si un script est lancé juste après `docker compose up` |
| Image de base Spark | `python:3.11-slim-bookworm` + `openjdk-17-jre-headless` (`Dockerfile:1-2`) | Identique (`optimisation_spark_mongodb/Dockerfile:2,5`) | Aucun écart |
| PySpark | `pyspark==3.5.3` (`Dockerfile:3`) | `pyspark==3.5.3` (`optimisation_spark_mongodb/Dockerfile:8`) | Identique |
| pymongo | `pymongo==4.10.1` (figé, `Dockerfile:3`) | `pymongo` (non figé, `optimisation_spark_mongodb/Dockerfile:8`) | Version non reproductible |
| pyarrow | `pyarrow==18.1.0` (`Dockerfile:3`) | **absent** | Non nécessaire : la branche n'utilise pas pyarrow (lecture Parquet directement via Spark, voir §4) |
| pandas / matplotlib | absents | ajoutés (`optimisation_spark_mongodb/Dockerfile:8`) | Nécessaires pour `graphiques.py` |
| Connecteur Mongo–Spark | `org.mongodb.spark:mongo-spark-connector_2.12:10.4.0` (`config/spark-defaults.conf:3`) | `mongo-spark-connector_2.12:10.5.0` (`optimisation_spark_mongodb/config.py:7`) | **Version différente** du connecteur — peut faire varier le comportement du pushdown/partitionneur entre les deux volets du projet |
| Spark master | `local[4]` (`config/spark-defaults.conf:1`) | `local[*]` (`optimisation_spark_mongodb/config.py:14`) | **Écart significatif** : utilise tous les cœurs de l'hôte au lieu d'un nombre fixe. Contredit `docs/protocole.md:2` qui fixe la référence commune à `local[4]` pour garantir des mesures comparables entre postes |
| Mémoire driver | `4g` (`config/spark-defaults.conf:2`) | `4g` (`optimisation_spark_mongodb/config.py:16`) | Identique |
| Fuseau horaire Spark SQL | `America/New_York` (`config/spark-defaults.conf:6`) | `UTC` (`optimisation_spark_mongodb/config.py:17`) | Différent — peut décaler les agrégations horaires (S1 date précise, C1/C2 par heure) |
| Journalisation des événements Spark (`eventLog`) | activée, dossier `results/events` (`config/spark-defaults.conf:7-8`) | **absente** de `config.py` | Aucun journal d'événements Spark n'est produit/conservé par la branche, contrairement à l'exigence du protocole (« conserver les journaux Spark ») |
| Déclaration du connecteur | via `--properties-file config/spark-defaults.conf` (fichier partagé) | codée en dur dans `SparkSession.builder` (`optimisation_spark_mongodb/config.py:10-23`) | Les deux volets du projet ne partagent plus un fichier de configuration commun |

**Non vérifiable depuis le dépôt :** nombre de cœurs et mémoire réellement alloués à Docker Desktop sur le poste du collaborateur (paramètre hors dépôt, dépend de sa machine). Le `README.md` de la branche (`optimisation_spark_mongodb/README.md:18`) demande seulement « au moins 6 Go » et recommande de ne garder qu'un seul mois de données « avec 8 Go de mémoire vive » (`optimisation_spark_mongodb/README.md:36`), ce qui suggère que les mesures n'ont peut-être pas toutes été faites avec les 3 mois complets — mais ceci n'est pas vérifiable sans journal d'exécution.

---

## 4. Données

### 4.1 Scripts concernés
- `optimisation_spark_mongodb/charger_donnees.py` (66 lignes) — téléchargement, nettoyage, import.
- `optimisation_spark_mongodb/banc_mesure.py:29` — lecture additionnelle du fichier `taxi_zone_lookup.csv` **directement en CSV via Spark**, sans passer par MongoDB.

### 4.2 Fichiers sources
- `yellow_tripdata_2024-01.parquet`, `-02`, `-03` (mêmes mois que `master`) — téléchargés depuis la même URL CloudFront (`charger_donnees.py:18,32`).
- `taxi_zone_lookup.csv` — téléchargé (`charger_donnees.py:19,33`) mais **jamais chargé dans MongoDB** (voir 4.4).

### 4.3 Transformations (`charger_donnees.py:40-59`)
Schéma réduit et renommé en français, différent du schéma brut utilisé par `master` :

| Champ source (parquet) | Champ MongoDB produit | Transformation |
|---|---|---|
| `tpep_pickup_datetime` | `depart` | cast timestamp |
| `tpep_dropoff_datetime` | `arrivee` | cast timestamp |
| `passenger_count` | `passagers` | cast int |
| `trip_distance` | `distance_km` | conversion miles→km (`× 1.609`, arrondi à 2 décimales) |
| `PULocationID` | `zone_depart` | cast int |
| `DOLocationID` | `zone_arrivee` | cast int |
| `payment_type` | `paiement` | cast int |
| `fare_amount` | `tarif` | cast double — **tarif de base uniquement**, pas `total_amount` |
| `tip_amount` | `pourboire` | cast double |
| *(calculé)* | `duree_min` | `(arrivee − depart)` en minutes, arrondi (`charger_donnees.py:57-59`) |

Filtrage de nettoyage (`charger_donnees.py:52-53`) : on ne garde que les trajets dont le mois de départ correspond au fichier source et dont `arrivee > depart` (élimine les trajets à durée nulle ou négative). Les autres champs du schéma TLC d'origine (tarifs annexes, péages, `RatecodeID`, `store_and_fwd_flag`, etc.) sont abandonnés — perte d'information par rapport au schéma complet importé par `scripts/import_data.py` sur `master`.

### 4.4 Schéma MongoDB, collections et volumes

| Base | Collection | Créée par | Nombre de documents |
|---|---|---|---|
| `taxis` | `trajets` | `charger_donnees.py:62-63` (écriture Spark, `mode("overwrite")`) | **Non vérifiable** — aucune exécution constatée (voir §8) |
| `taxis` | `zones` | — | **N'existe pas.** Le fichier `taxi_zone_lookup.csv` est téléchargé mais jamais écrit dans MongoDB ; `banc_mesure.py:29` le lit directement depuis le disque via `spark.read.csv(...)`, en contournement de MongoDB |
| `taxis` | `anomalies` | `requetes.py:88-92` (écriture par la requête C3, à l'exécution) | Non vérifiable |

**Vérification en lecture seule effectuée :** `db.adminCommand('listDatabases')` sur l'instance MongoDB partagée du projet (celle démarrée par `compose.yaml` racine) ne montre que les bases `admin`, `config`, `local` et `taxi` (celle de `master`, 9 554 778 trajets + 265 zones, cf. tâche précédente). **Aucune base `taxis` n'existe** — confirmation supplémentaire qu'aucun chargement de la branche n'a été exécuté sur l'environnement partagé (cette vérification n'a rien modifié).

**Index MongoDB :** aucun index permanent n'est créé par `charger_donnees.py`. Des index sont créés et supprimés de façon transitoire uniquement pendant la technique « index » du banc de mesure (`banc_mesure.py:102-109`), avec suppression systématique en fin de boucle (`banc_mesure.py:109`) — cohérent avec l'exigence du protocole de « restaurer les index secondaires après chaque scénario ».

---

## 5. Requêtes implémentées

Toutes les requêtes sont dans `optimisation_spark_mongodb/requetes.py`.

### S1 — simple
- **Objectif :** trajets d'une journée précise avec plus de quatre passagers.
- **Fichier/fonction :** `requetes.py:17-26`, fonction `s1(trajets, pushdown=True)`.
- **Logique :** filtre `depart` entre le 2024-02-14 00:00 et 2024-02-15 00:00 (bornes `>=`/`<`) et `passagers > 4` ; variante `pushdown=False` réécrit le filtre de date avec `date_format` (fonction non déléguable) et ajoute `passagers + 0` pour bloquer aussi le pushdown du filtre numérique (commentaire explicite `requetes.py:13-15`).
- **Opérations Spark :** `filter` + `count` (action).
- **Configuration de référence :** lecture complète par défaut du connecteur (pushdown automatique).
- **Variantes :** sans pushdown (fonction bloquante), avec pushdown automatique, pipeline d'agrégation MongoDB explicite (`banc_mesure.py:84-89`).

### S2 — simple
- **Objectif :** pourboire moyen par mode de paiement sur un mois (janvier 2024 choisi par le collaborateur).
- **Fichier/fonction :** `requetes.py:29-37`, fonction `s2(trajets, pushdown=True)`.
- **Logique :** filtre sur `depart` (plage `>=`/`<` ou `date_format` selon `pushdown`), puis `groupBy("paiement").agg(avg("pourboire"))`.
- **Opérations Spark :** `filter`, `groupBy`, `agg(avg)`, `collect`.
- **Configuration de référence :** pushdown automatique.
- **Variantes :** sans pushdown (`banc_mesure.py:90-91`). Pas de variante « pipeline d'agrégation explicite » testée pour S2, contrairement à S1.

### S3 — simple
- **Objectif :** nombre de trajets par zone de départ.
- **Fichier/fonction :** `requetes.py:40-42`, fonction `s3(trajets)`.
- **Logique :** `groupBy("zone_depart").count()`.
- **Opérations Spark :** `groupBy`, `count`, `collect`.
- **Configuration de référence / variantes :** testée uniquement sous l'angle du partitionneur (`banc_mesure.py:123`), pas de variante propre.

### C1 — complexe
- **Objectif :** jointure avec la table des zones, top 10 des couples arrondissement/heure.
- **Fichier/fonction :** `requetes.py:45-51`, fonction `c1(trajets, zones)`.
- **Logique :** jointure `trajets.zone_depart == zones.LocationID`, regroupement par `Borough` et heure de départ, tri décroissant, limite à 10.
- **Opérations Spark :** `join`, `groupBy`, `F.hour`, `orderBy(desc)`, `limit(10)`, `collect`.
- **Remarque importante :** le paramètre `zones` provient d'une lecture CSV locale (`banc_mesure.py:29`), **pas d'une collection MongoDB** — la jointure testée n'est donc pas une jointure Spark↔MongoDB mais Spark↔MongoDB + Spark↔fichier local.
- **Variantes :** partitionneur (`banc_mesure.py:124`), réduction du shuffle / broadcast (`banc_mesure.py:144`).

### C2 — complexe
- **Objectif :** 3 heures de pointe par zone + variation hebdomadaire du tarif moyen (fonctions de fenêtrage).
- **Fichier/fonction :** `requetes.py:54-66`, fonction `c2(trajets)`.
- **Logique :** `Window.partitionBy("zone_depart").orderBy(desc("count"))` + `rank()` pour les heures de pointe (`rang <= 3`) ; `Window.partitionBy("zone_depart").orderBy("semaine")` + `lag()` pour la variation de tarif semaine sur semaine.
- **Opérations Spark :** `groupBy`, `Window`, `rank`, `lag`, `collect` (deux résultats distincts retournés).
- **Variantes :** réduction du shuffle uniquement (`banc_mesure.py:146`, sans la variante « sans diffusion » puisqu'il n'y a pas de jointure, exclusion gérée explicitement par le code).

### C3 — complexe
- **Objectif :** détection de trajets anormaux + statistiques par zone/paiement + écriture MongoDB.
- **Fichier/fonction :** `requetes.py:69-97`, fonction `c3(trajets, cache="aucun", ecriture=None)`.
- **Logique :** anomalie = vitesse > 100 km/h **ou** (distance nulle et tarif > 50) ; option de mise en cache (`persist`) du DataFrame réutilisé 3 fois (stats par zone, stats par mode de paiement, écriture) ; mesure explicite du débit d'écriture (`time.perf_counter` autour du `.save()`, `requetes.py:87-97`).
- **Opérations Spark :** `filter`, `withColumn`, `persist`/`StorageLevel`, `groupBy`, `agg(avg)`, `write.format("mongodb")`.
- **Variantes :** cache (`banc_mesure.py:127-131`), options d'écriture `maxBatchSize`/`ordered` (`banc_mesure.py:149-158`).

---

## 6. Techniques d'optimisation

Toutes implémentées dans `optimisation_spark_mongodb/banc_mesure.py`, pilotées par lettre (`a` à `f`) via `TECHNIQUES` (`banc_mesure.py:161-165`).

### 1) Predicate pushdown (`technique_a`, `banc_mesure.py:82-92`)
- **Fonctionnement :** compare un filtre naturel (délégable à MongoDB) à un filtre écrit de façon à empêcher la délégation (`date_format`, `+0`), plus une variante où le pipeline d'agrégation MongoDB est fourni explicitement via l'option `aggregation.pipeline` (`banc_mesure.py:84-89`).
- **Paramètres testés :** 3 variantes pour S1, 2 pour S2 (pas de variante pipeline explicite pour S2).
- **Requêtes concernées :** S1, S2 — conforme à `docs/protocole.md:6`.
- **Lacune :** aucune vérification du plan physique Spark (`explain()`) n'est effectuée dans le code pour confirmer que le pushdown a réellement eu lieu, alors que `docs/protocole.md:13` l'exige explicitement (« Vérifier les options exactes et les plans physiques avant les mesures »). Seule la technique « index » (ci-dessous) capture un plan d'exécution (côté MongoDB, pas côté Spark).

### 2) Index MongoDB (`technique_b`, `banc_mesure.py:94-109`)
- **Fonctionnement :** recrée l'index avant chaque variante (`collection.drop_indexes()` puis `create_index`), capture le plan `explain()` MongoDB (IXSCAN/COLLSCAN) et le nombre de documents examinés.
- **Paramètres testés :** aucun index, index simple (`depart`), index composé (`depart`, `passagers`).
- **Requêtes concernées :** S1 uniquement — conforme à `docs/protocole.md:7`.
- **Code pertinent :** `banc_mesure.py:96-108` ; nettoyage final `banc_mesure.py:109`.

### 3) Partitionnement du connecteur (`technique_c`, `banc_mesure.py:112-124`)
- **Fonctionnement :** fait varier l'option `partitioner` du connecteur Mongo–Spark.
- **Paramètres testés :** `AutoBucketPartitioner` (référence), `SamplePartitioner` à 32/64/128 Mo, `PaginateBySizePartitioner` (une seule taille testée, pas de déclinaison 32/64/128 pour celui-ci).
- **Requêtes concernées :** S3, C1 — conforme à `docs/protocole.md:8`.
- **Lacune mineure :** le protocole demande « 32/64/128 Mo si supportés » pour chaque partitionneur ; seul `SamplePartitioner` reçoit ces trois tailles, `PaginateBySizePartitioner` n'en reçoit qu'une.

### 4) Mise en cache (`technique_d`, `banc_mesure.py:127-131`)
- **Fonctionnement :** fait varier le niveau de persistance du DataFrame d'anomalies réutilisé 3 fois dans C3.
- **Paramètres testés :** aucun, `MEMORY_ONLY`, `MEMORY_AND_DISK`.
- **Requêtes concernées :** C3 — conforme à `docs/protocole.md:9`.
- **Écart avec le protocole :** `docs/protocole.md:9` demande explicitement « aucun, cache(), persist mémoire/disque (vérifier niveaux distincts) », soit 4 cas logiques. Le code ne teste pas `.cache()` en tant que variante nommée séparée (il est en pratique équivalent à `MEMORY_AND_DISK` côté DataFrame, mais ce n'est ni testé ni documenté comme tel dans le code).

### 5) Réduction du shuffle (`technique_e`, `banc_mesure.py:134-146`)
- **Fonctionnement :** fait varier le seuil de jointure par diffusion (`autoBroadcastJoinThreshold`), l'activation de l'AQE et le nombre de partitions de shuffle.
- **Paramètres testés :** référence (défauts), sans diffusion (`-1`), sans AQE à 200/50/8 partitions.
- **Requêtes concernées :** C1 (toutes variantes) et C2 (toutes sauf « sans diffusion », exclue car C2 ne comporte pas de jointure — logique correctement conditionnée dans le code, `banc_mesure.py:145`).
- **Conformité :** correspond bien à `docs/protocole.md:10`.

### 6) Optimisation des écritures MongoDB (`technique_f`, `banc_mesure.py:149-158`)
- **Fonctionnement :** fait varier `maxBatchSize` et `ordered` sur l'écriture des anomalies (C3).
- **Paramètres testés :** référence (512, ordonné), 2 000, 10 000, 10 000 non ordonné.
- **Requêtes concernées :** C3 — conforme à `docs/protocole.md:11`.
- **Écart avec le protocole :** « ordered=false » n'est testé qu'en combinaison avec `maxBatchSize=10000` (`banc_mesure.py:155`), jamais isolément à un autre lot ; deux variables changent simultanément dans cette dernière variante, ce qui contrevient au principe « une variable à la fois » (`docs/protocole.md:19`) pour cette comparaison précise.

---

## 7. Métriques et protocole expérimental

Logique centralisée dans `mesurer()` (`banc_mesure.py:51-79`).

### 7.1 Métriques collectées
| Métrique | Colonne CSV | Méthode de collecte | Unité |
|---|---|---|---|
| Temps d'exécution | `temps_s` | `time.perf_counter()` autour de l'appel de la requête (`banc_mesure.py:60-62`) | secondes, arrondi à 2 décimales |
| Documents lus | `documents_lus` | Delta `inputRecords` via l'API REST Spark `/stages?status=complete` (`banc_mesure.py:39-43,66`) | nombre de documents |
| Octets lus | `octets_lus` | Delta `inputBytes` (API REST) | octets |
| Octets de shuffle (lecture) | `shuffle_lecture_octets` | Delta `shuffleReadBytes` (API REST) | octets |
| Octets de shuffle (écriture) | `shuffle_ecriture_octets` | Delta `shuffleWriteBytes` (API REST) | octets |
| Nombre de tâches | `taches` | Delta `numTasks` (API REST) | nombre |
| Mémoire en cache | `memoire_cache_octets` | Somme `memoryUsed` via `/storage/rdd` (`banc_mesure.py:46-48`) | octets |
| (technique b) Plan MongoDB | `parcours_mongodb`, `documents_examines_mongodb` | `collection.find(...).explain()` pymongo (`banc_mesure.py:105-107`) | IXSCAN/COLLSCAN, nombre |
| (techniques d, f) Débit d'écriture | `docs_ecrits`, `debit_ecriture_docs_s` | calcul interne à `c3()` (`requetes.py:93-97`) | documents, documents/s |

### 7.2 Répétitions, échauffement, statistiques
- `REPETITIONS = 5` (`banc_mesure.py:22`), **une exécution d'échauffement non comptée** avant la boucle mesurée (`banc_mesure.py:55`) — conforme à `docs/protocole.md:17` (« échauffement non compté, cinq mesures »).
- **Écart :** le protocole demande « médiane et min/max » (`docs/protocole.md:17`). Le script `graphiques.py:14-17` ne calcule que la **médiane** (`groupby(...).median(numeric_only=True)`) ; aucune colonne min/max n'est produite. Les 5 valeurs brutes restent toutefois présentes dans `resultats.csv` (une ligne par essai), donc le min/max resterait calculable a posteriori si ce fichier existait — mais il n'existe pas (voir §8).

### 7.3 Conditions de cache
- `spark.catalog.clearCache()` est appelé avant **chaque** essai mesuré (`banc_mesure.py:58`), y compris pour la technique de cache elle-même. Ceci n'invalide pas la mesure : dans `c3()`, le DataFrame `anomalies` est recréé et `persist()`é à l'intérieur de chaque appel (`requetes.py:80-81`), donc le cache testé est la réutilisation **intra-exécution** (3 usages du même DataFrame), pas la persistance **entre** essais. Cette distinction n'est pas documentée explicitement dans le code ou le README de la branche.
- Le protocole précise que « redémarrer Spark ne vide pas MongoDB » (`docs/protocole.md:17`) ; rien dans le code ne gère ou ne documente l'état du cache MongoDB/OS entre les variantes (ex. page cache du système), qui reste un facteur **non contrôlé et non vérifiable**.

### 7.4 Vérification de l'équivalence des résultats entre variantes
- **Non implémentée.** Aucune ligne de code ne compare les résultats renvoyés par deux variantes d'une même requête (ex. count S1 avec vs sans pushdown, lignes C1 avec partitionneur A vs B). Le protocole l'exige explicitement (« ne pas supposer que les paramètres par défaut désactivent les optimisations » et vérification des plans, `docs/protocole.md:13`). C'est une lacune transversale à toutes les techniques.

### 7.5 Métriques du protocole non collectées
- **Durée maximale de tâche** (`max_task_ms` dans le protocole) : absente de `metriques_spark()` (`banc_mesure.py:39-43`) — seul le *nombre* de tâches est collecté, pas leur durée individuelle maximale.
- **Spill (mémoire/disque)** : absent — aucune clé `memoryBytesSpilled`/`diskBytesSpilled` n'est lue depuis l'API Spark.
- **Journalisation des événements Spark** : `config.py` n'active pas `spark.eventLog.enabled` (contrairement à `config/spark-defaults.conf:7-8` sur `master`) — aucun journal rejouable n'est conservé.
- **Explain MongoDB** pour les techniques autres que l'index (ex. pushdown) : absent.
- **CPU/RAM via `docker stats`** : qualifiés de facultatifs par le protocole ; aucune trace dans le code de la branche, non vérifiable.

### 7.6 Biais expérimentaux identifiés
1. **`local[*]` au lieu de `local[4]`** (`config.py:14`) : les mesures de temps dépendent du nombre de cœurs réels de la machine du collaborateur, ce qui casse la comparabilité avec la référence commune `local[4]` fixée par `docs/protocole.md:2` et avec le travail réalisé côté `master`.
2. **Connecteur 10.5.0 au lieu de 10.4.0** : un changement de version du connecteur peut modifier le comportement par défaut du pushdown ou du partitionneur entre les deux volets du projet.
3. **Absence de contrôle du cache OS/MongoDB entre variantes** : non traité, non documenté, non vérifiable depuis le dépôt.
4. **Ordre d'exécution fixe** (toujours dans l'ordre d'écriture du dictionnaire `variantes`, jamais randomisé) : risque de biais si une ressource externe (cache disque, charge machine) dérive avec le temps au fil d'une longue session de mesure.
5. **Technique f, variante « 10 000 non ordonnées » fait varier deux paramètres à la fois** (voir §6.6) — confond l'effet de la taille de lot et celui de l'ordre.

---

## 8. Tests et résultats

### 8.1 Preuves recherchées
- Fichier de résultats `optimisation_spark_mongodb/resultats/resultats.csv` (chemin attendu d'après `banc_mesure.py:23` et le README de la branche) : **absent** du dépôt et absent du système de fichiers local après checkout de la branche.
- Résumé `resultats/resume_medianes.csv` et graphiques `resultats/<technique>.png` (attendus d'après `graphiques.py:17,28`) : **absents**.
- Journaux Spark / `results/events` : **absents** (aucun `eventLog` configuré côté branche, voir §7.5).
- Recherche exhaustive dans tout l'historique Git (toutes branches, tous commits) de fichiers `*.csv`, `*.png` ou d'un dossier `resultats` : seul le fichier `results/measurements.csv` de `master` (vide, en-têtes seules) est trouvé. Aucun résultat propre à la branche n'a jamais été commité.
- Vérification MongoDB (lecture seule, sans modification) : la base `taxis` attendue par `config.py:6` **n'existe pas** dans l'instance MongoDB partagée du projet.

### 8.2 Conclusion — statut réel des tests

| Catégorie | Statut |
|---|---|
| Tests **implémentés** (code) | Les 6 requêtes (S1, S2, S3, C1, C2, C3) et les 6 techniques (a à f) sont intégralement codées dans `requetes.py` et `banc_mesure.py`. |
| Tests **effectivement exécutés** | **Aucune preuve trouvée.** Ni fichier de résultats, ni graphique, ni journal, ni base de données peuplée. Il n'est pas possible d'affirmer qu'un seul des scripts (`charger_donnees.py`, `banc_mesure.py`, `graphiques.py`) a été exécuté avec succès de bout en bout sur l'environnement du collaborateur, ni sur l'environnement partagé. |
| Tests **restant à réaliser** | L'ensemble du protocole de mesure (chargement des données, exécution des 6 techniques, agrégation des médianes/min/max, vérification des plans et de l'équivalence des résultats) reste à faire. |

**Aucune mesure chiffrée (temps d'exécution, gain de performance, débit, taux de pushdown, etc.) n'est disponible pour cette branche.** Conformément à la consigne, aucun chiffre n'est inventé ou extrapolé dans ce rapport.

---

## 9. Bilan et travail restant

| Technique | État d'implémentation | Requêtes concernées | Métriques disponibles dans le code | Tests réalisés | Résultats disponibles | Problèmes identifiés | Travail restant |
|---|---|---|---|---|---|---|---|
| **Predicate pushdown** | Implémentée (`banc_mesure.py:82-92`, `requetes.py:17-37`) | S1, S2 | temps, I/O, shuffle, tâches, cache | Aucun constaté | Aucun | Pas de vérification du plan physique Spark (`explain`) ; pas de variante pipeline explicite pour S2 | Exécuter, vérifier les plans `explain()`, comparer l'équivalence des résultats pushdown/non-pushdown |
| **Index MongoDB** | Implémentée (`banc_mesure.py:94-109`) | S1 | temps + plan MongoDB (IXSCAN/COLLSCAN) + docs examinés | Aucun constaté | Aucun | Aucun majeur identifié dans le code | Exécuter et consigner les résultats |
| **Partitionneur du connecteur** | Implémentée (`banc_mesure.py:112-124`) | S3, C1 | temps, I/O, shuffle, tâches | Aucun constaté | Aucun | `PaginateBySizePartitioner` non décliné en 32/64/128 Mo comme `SamplePartitioner` ; jointure C1 utilise des zones en CSV local, pas MongoDB | Exécuter ; envisager de décliner les tailles pour Paginate ; clarifier si le choix « zones en CSV » est volontaire |
| **Mise en cache** | Implémentée (`banc_mesure.py:127-131`) | C3 | temps, mémoire cache, débit écriture | Aucun constaté | Aucun | Pas de variante `.cache()` distincte testée (seulement `MEMORY_ONLY`/`MEMORY_AND_DISK`/aucun) | Exécuter ; ajouter si besoin la variante `.cache()` explicite pour coller au protocole |
| **Réduction du shuffle** | Implémentée (`banc_mesure.py:134-146`) | C1, C2 | temps, shuffle, tâches | Aucun constaté | Aucun | Aucun majeur identifié dans le code (exclusion correcte de C2 pour la variante broadcast) | Exécuter et consigner les résultats |
| **Optimisation des écritures MongoDB** | Implémentée (`banc_mesure.py:149-158`) | C3 | débit d'écriture, docs écrits, temps | Aucun constaté | Aucun | Variante « 10 000 non ordonnées » change deux paramètres à la fois (batch + ordered) | Exécuter ; ajouter une variante « 512/2000 non ordonnées » pour isoler l'effet de `ordered` |

### Travail restant transversal (toutes techniques)
1. **Exécuter réellement le pipeline** : `charger_donnees.py` puis `banc_mesure.py a` à `f`, puis `graphiques.py`.
2. **Ajouter le calcul des min/max** (pas seulement la médiane) dans `graphiques.py`.
3. **Ajouter les métriques manquantes** : durée maximale de tâche, spill mémoire/disque, activer `eventLog` pour conserver les journaux Spark, capturer `explain()` côté Spark pour le pushdown.
4. **Ajouter une vérification d'équivalence des résultats** entre variantes d'une même requête.
5. **Harmoniser l'environnement** avec la référence commune du projet (`local[4]`, connecteur 10.4.0, fuseau horaire America/New_York, image MongoDB figée `7.0`) ou documenter explicitement pourquoi la branche s'en écarte.
6. **Décider de l'intégration** : la branche duplique actuellement toute l'infrastructure dans un sous-dossier séparé plutôt que de s'intégrer dans `src/queries`, `src/optimizations`, `src/metrics` prévus par le dépôt — à trancher avant toute fusion.
7. **Charger la collection `zones` dans MongoDB** (actuellement seulement lue en CSV local), si l'intention est de tester une vraie jointure Spark↔MongoDB conforme au protocole.

---

## 10. Informations manquantes ou non vérifiables depuis le dépôt

- Nombre de cœurs et mémoire réellement alloués à Docker Desktop sur le poste du collaborateur.
- Si les scripts ont été exécutés localement par le collaborateur sans jamais commiter/pousser les résultats (possible mais invérifiable) — seule certitude : rien n'a été poussé sur `origin/ajout-optimisation-spark-mongodb`, et la base `taxis` n'existe pas sur l'instance MongoDB partagée de ce projet.
- Les 3 mois de données (janvier à mars 2024) ont-ils tous été chargés, ou seulement un (le README de la branche suggère de n'en garder qu'un pour les postes à 8 Go, `optimisation_spark_mongodb/README.md:36`) — non vérifiable sans exécution.
- Toute communication (hors dépôt) entre les collaborateurs sur la répartition du travail A/B définie dans `docs/protocole.md:19`.
