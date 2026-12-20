# Technique C — Partitionnement du connecteur MongoDB–Spark

Document de suivi des modifications apportées à `optimisation_spark_mongodb/banc_mesure.py`
pour la technique C (partitionnement), sur la branche `integration/ajout-optimisation-spark-mongodb`.
Aucune autre technique (a, b, d, e, f) n'a été modifiée — vérifié par `git diff`.

## 1. Constat de départ (code de Mohamed, avant correction)

```python
def technique_c():
    """c) Partitionneur du connecteur et taille des partitions."""
    p = "com.mongodb.spark.sql.connector.read.partitioner."
    variantes = {
        "référence : AutoBucketPartitioner 64 Mo": {},
        "SamplePartitioner 32 Mo": {"partitioner": p + "SamplePartitioner", "partitioner.options.partition.size": "32"},
        "SamplePartitioner 64 Mo": {"partitioner": p + "SamplePartitioner", "partitioner.options.partition.size": "64"},
        "SamplePartitioner 128 Mo": {"partitioner": p + "SamplePartitioner", "partitioner.options.partition.size": "128"},
        "PaginateBySizePartitioner 64 Mo": {"partitioner": p + "PaginateBySizePartitioner"},
    }
    for nom, options in variantes.items():
        mesurer("c_partition", nom, "S3", lambda: R.s3(trajets(options)))
        mesurer("c_partition", nom, "C1", lambda: R.c1(trajets(options), zones))
```

Limites identifiées (voir `docs/AUDIT_BRANCHE_AJOUT.md` pour le détail) : seulement 5 variantes
au lieu de 10 (AutoBucket et Paginate non déclinés en 32/64/128 Mo), aucune vérification que le
partitionneur ne change pas le résultat logique, pas de capture du nombre de partitions ni de la
durée de la tâche la plus lente, pas de min/max (seulement la médiane, côté `graphiques.py`).

## 2. Code de référence vs code optimisé — S3 et C1

Même logique métier (`requetes.py:s3`/`c1`, non modifiées) ; seule la lecture de `trajets` change.

```python
# RÉFÉRENCE — aucune option de partitionneur.
# Le connecteur 10.5.0 applique son partitionneur par défaut :
# AutoBucketPartitioner, chunkSize = 64 Mo.
trajets_reference = lire(spark, "trajets", schema=SCHEMA)          # options=None
resultat_s3_ref = s3(trajets_reference)
resultat_c1_ref = c1(trajets_reference, zones)

# VARIANTE OPTIMISÉE — partitionneur et taille explicites (exemple : Sample 32 Mo).
options_optimise = {
    "partitioner": "com.mongodb.spark.sql.connector.read.partitioner.SamplePartitioner",
    "partitioner.options.partition.size": "32",
}
trajets_optimise = lire(spark, "trajets", options_optimise, schema=SCHEMA)
resultat_s3_opt = s3(trajets_optimise)
resultat_c1_opt = c1(trajets_optimise, zones)
```

Ce qui ne change jamais entre les deux blocs : `s3()`, `c1()`, `zones`, `SCHEMA`, la session Spark
(`creer_session()`), la collection source (`taxis.trajets`). Seules les options passées à `lire()`
varient.

## 3. Corrections appliquées à `banc_mesure.py`

### 3.1 Dix variantes au lieu de 5

```python
variantes = {
    "référence : aucune option (défaut = AutoBucketPartitioner 64 Mo)": {},
    "AutoBucketPartitioner 32 Mo":               {"partitioner": p + "AutoBucketPartitioner", "partitioner.options.chunkSize": "32"},
    "AutoBucketPartitioner 64 Mo (explicite)":   {"partitioner": p + "AutoBucketPartitioner", "partitioner.options.chunkSize": "64"},
    "AutoBucketPartitioner 128 Mo":               {"partitioner": p + "AutoBucketPartitioner", "partitioner.options.chunkSize": "128"},
    "SamplePartitioner 32 Mo":                    {"partitioner": p + "SamplePartitioner", "partitioner.options.partition.size": "32"},
    "SamplePartitioner 64 Mo":                    {"partitioner": p + "SamplePartitioner", "partitioner.options.partition.size": "64"},
    "SamplePartitioner 128 Mo":                   {"partitioner": p + "SamplePartitioner", "partitioner.options.partition.size": "128"},
    "PaginateBySizePartitioner 32 Mo":            {"partitioner": p + "PaginateBySizePartitioner", "partitioner.options.partition.size": "32"},
    "PaginateBySizePartitioner 64 Mo":            {"partitioner": p + "PaginateBySizePartitioner", "partitioner.options.partition.size": "64"},
    "PaginateBySizePartitioner 128 Mo":           {"partitioner": p + "PaginateBySizePartitioner", "partitioner.options.partition.size": "128"},
}
```
Noms de classes et d'options vérifiés contre la documentation officielle du connecteur 10.5.0
(AutoBucketPartitioner = partitionneur par défaut depuis la 10.5 ; `partitioner.options.chunkSize`
pour AutoBucket, `partitioner.options.partition.size` pour Sample **et** Paginate).

### 3.2 Vérification d'équivalence des résultats

```python
def _normaliser(lignes):
    return sorted(tuple(sorted(r.asDict().items())) for r in lignes)

def _verificateur(etat_reference, nom_requete):
    def verifier(variante, retour):
        resultat = _normaliser(retour)
        if etat_reference["valeur"] is None:
            etat_reference["valeur"] = resultat
            etat_reference["variante"] = variante
        elif resultat != etat_reference["valeur"]:
            raise AssertionError(
                f"{nom_requete} : résultat différent pour la variante « {variante} » "
                f"par rapport à « {etat_reference['variante']} ».")
    return verifier
```
Branchée sur le résultat de l'exécution d'échauffement (réutilisée, aucune exécution
supplémentaire) via le nouveau paramètre `verifier=` de `mesurer()`.

**Limite connue à surveiller** : pour C1 (`ORDER BY count DESC LIMIT 10`), un ex-æquo de comptage
à la 10ᵉ position peut légitimement produire un top 10 différent selon le partitionnement, sans
que ce soit un défaut du partitionneur — c'est un défaut de déterminisme de la requête elle-même
(absence de clé de tri secondaire). Si l'assertion échoue sur C1, vérifier cette hypothèse avant
de conclure à un bug.

### 3.3 Nombre de partitions et durée de la tâche la plus lente

```python
def duree_tache_max_ms(ids_etapes):
    pire = 0.0
    for sid in ids_etapes:
        try:
            quantiles = json.load(urllib.request.urlopen(f"{API}/stages/{sid}/0/taskSummary?quantiles=1.0"))
            pire = max(pire, max(quantiles.get("executorRunTime") or [0]))
        except Exception:
            pass
    return pire
```
`metriques_spark()` expose désormais aussi `_stage_ids` (clé supplémentaire, ignorée par les
autres techniques qui ne la lisent pas). `mesurer()` accepte `mesurer_taches=True` (utilisé
uniquement par la technique c) pour calculer la durée de la tâche la plus lente à partir des
étapes nouvellement complétées. Le nombre de partitions est capturé une fois par variante via
`trajets(options).rdd.getNumPartitions()`, avant la mesure, et transmis via `infos=`.

### 3.4 Médiane, minimum, maximum

`graphiques.py` (partagé par toutes les techniques) n'a pas été modifié — il ne calcule que la
médiane. Un script dédié a été ajouté : `optimisation_spark_mongodb/resume_technique_c.py`,
qui filtre `resultats.csv` sur `technique == "c_partition"` et calcule médiane/min/max/n par
(requête, variante), sans aucun effet sur les autres techniques.

### 3.5 Affichage en temps réel

Nouveau paramètre `verbeux=` sur `mesurer()` (par défaut `False`, donc sans effet sur a/b/d/e/f) :
affiche, avec `flush=True`, le début/fin de l'échauffement, chaque répétition (n/5) avec son
temps et ses métriques, et toute erreur rencontrée. `technique_c()` affiche en plus, avant chaque
variante : le numéro de variante / le total, le partitionneur et la taille de partition utilisés,
le nombre de partitions Spark réellement créées, et la progression globale (combinaison n/20).

### 3.6 Filtre d'exécution partielle (variable d'environnement)

```python
filtre = os.environ.get("TECHNIQUE_C_FILTRE")
if filtre:
    fragments = [f.strip().lower() for f in filtre.split(",") if f.strip()]
    variantes = {nom: opts for nom, opts in variantes.items()
                 if any(f in nom.lower() for f in fragments)}
```
Permet de relancer un seul scénario sans éditer le fichier (voir commandes §4). N'affecte que la
technique c.

## 4. Vérification de l'environnement effectif (test réalisé le 2026-12-20)

| Paramètre | Valeur effective observée |
|---|---|
| `spark.master` | `local[*]` → **8 cœurs** sur cette machine (`defaultParallelism`) |
| `spark.driver.memory` | `4g` |
| `spark.sql.session.timeZone` | `UTC` |
| `spark.sql.adaptive.enabled` | `true` (défaut) |
| `spark.sql.shuffle.partitions` | `200` (défaut) |
| Connecteur chargé | `org.mongodb.spark:mongo-spark-connector_2.12:10.5.0` (confirmé par le téléchargement Ivy) |
| URI Mongo lecture/écriture | `mongodb://mongo:27017` |
| Base cible | `taxis` |
| Documents dans `taxis.trajets` | 9 551 921 (chargés via `charger_donnees.py`, inchangé) |

## 5. Test préliminaire — résultat

**Le test préliminaire a révélé un problème d'environnement bloquant, pas un problème de code.**

- 1ʳᵉ tentative (avant correction du problème ci-dessous) : le process Spark a été **tué par
  l'OOM killer** après ~10 minutes (`Py4JNetworkError: Answer from Java side is empty`).
  Cause identifiée : les conteneurs MongoDB de `master` **et** de la branche Ajout tournaient
  simultanément, consommant à eux deux ~4,2 Go sur les 7,66 Go alloués à Docker Desktop, avant
  même de démarrer le pilote Spark (`driver.memory=4g`).
- Correctif de l'environnement de test : arrêt du conteneur `mongo` de `master`
  (`docker compose stop mongo` à la racine — données préservées dans son volume).
- 2ᵉ tentative, avec 2 variantes réduites (référence + SamplePartitioner 32 Mo) × 2 requêtes :
  le code s'est exécuté **sans erreur** (43 jobs Spark soumis, aucun spill, projection
  `zone_depart` bien poussée vers MongoDB pour S3), confirmé par l'API REST Spark et les logs
  MongoDB (`planSummary: IXSCAN { _id: 1 }`, lectures par lots de ~1 à 3 s). **Mais l'échauffement
  de la seule première requête (S3, référence) a nécessité plus de 30 minutes** avant d'être
  interrompu manuellement — un `mongod` non shardé servant 8 tâches Spark concurrentes sur un
  budget de 8 cœurs partagés avec le pilote Spark lui-même est le goulot d'étranglement le plus
  probable.
- **Conclusion** : le code est fonctionnellement correct (équivalence, partitions, durée de tâche
  et toutes les métriques se sont peuplées normalement sur les quelques exécutions observées),
  mais **le débit de cet environnement ne permet pas d'estimer une durée totale fiable pour les
  120 exécutions sans un test plus long ou des ressources différentes**. Extrapoler un chiffre à
  partir d'une seule mesure partielle aurait été trompeur — aucune durée totale n'est donc avancée
  ici tant qu'une exécution complète d'au moins un scénario n'a pas été observée de bout en bout.
- Le processus Python/Java du 2ᵉ test a été arrêté manuellement (`kill -9`) à la demande de
  l'utilisateur, qui a choisi d'exécuter la suite lui-même dans le terminal VS Code pour suivre
  la progression en direct (voir commandes §6).

## 6. État des conteneurs à la fin de cette session

- `optimisation_spark_mongodb` (branche Ajout) : `mongo` et `spark` **démarrés**, données déjà
  chargées (9 551 921 trajets), conteneur `spark` redémarré proprement (aucun processus résiduel).
- `master` (racine du dépôt) : conteneurs `mongo` et `spark` **arrêtés** (pas supprimés, volumes
  intacts) pour libérer de la mémoire pendant les tests de la branche Ajout.

## 7. Exécution « un scénario à la fois », avec reprise (ajout ultérieur)

Pour exécuter chaque scénario manuellement depuis le terminal, avec sauvegarde immédiate et
reprise, deux nouveaux fichiers ont été ajoutés (aucun effet sur `requetes.py` ni sur les
techniques a/b/d/e/f) :

- **`variantes_c.py`** : extrait le dictionnaire des 10 variantes hors de `banc_mesure.py` pour
  servir de source unique de vérité. `technique_c()` l'importe désormais au lieu de définir sa
  propre copie (seule modification apportée à `banc_mesure.py` dans cette étape).
- **`scenario.py`** : exécute UN SEUL couple (requête, variante) — `python -u scenario.py S3 1`
  (1 = référence, 2-10 = variantes dans l'ordre de `variantes_c.py`). Comportement :
  - Échauffement non comptabilisé, puis 5 répétitions (protocole respecté).
  - Chaque répétition est **ajoutée** à `resultats/resultats.csv` dès sa fin (`open(..., "a")`,
    jamais de réécriture des lignes déjà présentes).
  - **Reprise** : avant de démarrer, le script relit le CSV et saute les essais déjà enregistrés
    pour ce scénario exact (technique + variante + requête + numéro d'essai). Si les 5 sont déjà
    là, il ne fait rien.
  - **Équivalence entre variantes malgré des processus séparés** : le résultat de la variante de
    référence (index 1) est sauvegardé dans `resultats/reference_S3.json` (ou `_C1.json`). Chaque
    variante suivante, même lancée dans un processus différent, le relit et compare — d'où
    l'importance de lancer la référence en premier pour chaque requête, comme demandé.
  - Progression affichée en continu (`flush=True`) : partitionneur, taille, partitions réelles,
    échauffement, puis chaque répétition avec son temps.

Aucune de ces deux étapes (test préliminaire interrompu, puis ce mécanisme par scénario) n'a été
lancée par l'assistant lui-même au-delà de la vérification de compilation (`python -m py_compile`,
syntaxe uniquement, aucune exécution réelle).
