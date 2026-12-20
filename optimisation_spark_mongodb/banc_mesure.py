"""Banc de mesure : exécute chaque requête avec chaque variante d'une technique,
relève les métriques et les enregistre dans resultats/resultats.csv.

Usage :
  python banc_mesure.py            toutes les techniques (plusieurs heures)
  python banc_mesure.py a b        seulement les techniques a et b
"""
import csv
import json
import os
import statistics
import sys
import time
import urllib.request
from datetime import datetime

from pymongo import MongoClient

import requetes as R
from config import BASE, MONGO_URI, creer_session, lire
from variantes_c import VARIANTES as _VARIANTES_C

REPETITIONS = 5
FICHIER = "resultats/resultats.csv"

spark = creer_session()
spark.sparkContext.setLogLevel("ERROR")
API = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}"
collection = MongoClient(MONGO_URI)[BASE]["trajets"]
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)
SCHEMA = lire(spark, "trajets").schema   # schéma lu une fois pour toutes
resultats = []


def trajets(options=None):
    """Lecture de la collection trajets avec des options du connecteur."""
    return lire(spark, "trajets", options, SCHEMA)


def metriques_spark():
    """Totaux de toutes les étapes Spark terminées, lus dans l'API de Spark UI.
    La clé _stage_ids (liste des identifiants d'étapes déjà vues) sert uniquement
    à la technique c (durée de la tâche la plus lente) ; les autres techniques
    l'ignorent, comme toute clé qu'elles ne lisent pas explicitement."""
    etapes = json.load(urllib.request.urlopen(API + "/stages?status=complete"))
    cles = ["inputRecords", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes", "numTasks"]
    totaux = {cle: sum(etape[cle] for etape in etapes) for cle in cles}
    totaux["_stage_ids"] = {etape["stageId"] for etape in etapes}
    return totaux


def duree_tache_max_ms(ids_etapes):
    """Durée (ms) de la tâche la plus lente parmi les étapes données (API Spark UI).
    Utilisée uniquement par la technique c (mesurer_taches=True)."""
    pire = 0.0
    for sid in ids_etapes:
        try:
            quantiles = json.load(urllib.request.urlopen(
                f"{API}/stages/{sid}/0/taskSummary?quantiles=1.0"))
            valeurs = quantiles.get("executorRunTime") or [0]
            pire = max(pire, max(valeurs))
        except Exception:
            pass
    return pire


def memoire_cache():
    """Mémoire occupée par les DataFrames en cache (onglet Storage)."""
    return sum(rdd["memoryUsed"] for rdd in json.load(urllib.request.urlopen(API + "/storage/rdd")))


def mesurer(technique, variante, requete, fonction, conf=None, infos=None,
            mesurer_taches=False, verifier=None, verbeux=False):
    """Une exécution d'échauffement, puis REPETITIONS exécutions mesurées.

    mesurer_taches : si True, ajoute la durée (ms) de la tâche la plus lente
        de chaque essai (coûte un appel API supplémentaire par étape créée ;
        réservé à la technique c pour ne pas ralentir les autres techniques).
    verifier : fonction optionnelle (variante, retour_echauffement) -> None,
        appelée sur le résultat de l'exécution d'échauffement pour vérifier
        l'équivalence logique entre variantes (technique c).
    verbeux : si True, affiche la progression détaillée (échauffement, chaque
        répétition, métriques, erreurs) en temps réel avec flush=True. Laissé
        à False par défaut pour ne rien changer à l'affichage des techniques
        a, b, d, e, f, qui ne passent pas ce paramètre."""
    for cle, valeur in (conf or {}).items():
        spark.conf.set(cle, valeur)
    if verbeux:
        print(f"    échauffement ({requete}, {variante})...", end=" ", flush=True)
    debut_echauffement = time.perf_counter()
    try:
        retour_echauffement = fonction()
    except Exception as exc:
        if verbeux:
            print(f"ERREUR pendant l'échauffement : {exc}", flush=True)
        raise
    if verbeux:
        print(f"terminé en {time.perf_counter() - debut_echauffement:.1f} s", flush=True)
    if verifier is not None:
        verifier(variante, retour_echauffement)
    temps = []
    for essai in range(1, REPETITIONS + 1):
        if verbeux:
            print(f"    répétition {essai}/{REPETITIONS}...", end=" ", flush=True)
        spark.catalog.clearCache()
        avant = metriques_spark()
        debut = time.perf_counter()
        try:
            retour = fonction()
        except Exception as exc:
            if verbeux:
                print(f"ERREUR : {exc}", flush=True)
            raise
        duree = time.perf_counter() - debut
        apres = metriques_spark()
        ligne = {"technique": technique, "variante": variante, "requete": requete,
                 "essai": essai, "temps_s": round(duree, 2),
                 "documents_lus": apres["inputRecords"] - avant["inputRecords"],
                 "octets_lus": apres["inputBytes"] - avant["inputBytes"],
                 "shuffle_lecture_octets": apres["shuffleReadBytes"] - avant["shuffleReadBytes"],
                 "shuffle_ecriture_octets": apres["shuffleWriteBytes"] - avant["shuffleWriteBytes"],
                 "taches": apres["numTasks"] - avant["numTasks"],
                 "memoire_cache_octets": memoire_cache()}
        if mesurer_taches:
            nouvelles_etapes = apres["_stage_ids"] - avant["_stage_ids"]
            ligne["duree_tache_max_ms"] = round(duree_tache_max_ms(nouvelles_etapes), 1)
        ligne.update(infos or {})
        if isinstance(retour, dict):
            ligne.update(retour)
        resultats.append(ligne)
        temps.append(duree)
        if verbeux:
            extra = f", tâche max {ligne['duree_tache_max_ms']} ms" if mesurer_taches else ""
            print(f"{duree:.2f} s (documents lus : {ligne['documents_lus']}, "
                  f"tâches : {ligne['taches']}, shuffle lecture : {ligne['shuffle_lecture_octets']} o"
                  f"{extra})", flush=True)
    for cle in (conf or {}):
        spark.conf.unset(cle)
    print(f"{technique:12} {requete:3} {variante:40} médiane {statistics.median(temps):7.2f} s", flush=True)


def technique_a():
    """a) Transfert des filtres et des projections vers MongoDB (pushdown)."""
    pipeline = ('[{"$match": {"depart": {"$gte": {"$date": "2024-02-14T00:00:00Z"},'
                ' "$lt": {"$date": "2024-02-15T00:00:00Z"}}, "passagers": {"$gt": 4}}}]')
    mesurer("a_pushdown", "sans pushdown (filtre avec fonction)", "S1", lambda: R.s1(trajets(), pushdown=False))
    mesurer("a_pushdown", "référence : pushdown automatique", "S1", lambda: R.s1(trajets()))
    mesurer("a_pushdown", "pipeline d'agrégation MongoDB", "S1",
            lambda: R.s1(trajets({"aggregation.pipeline": pipeline})))
    mesurer("a_pushdown", "sans pushdown (filtre avec fonction)", "S2", lambda: R.s2(trajets(), pushdown=False))
    mesurer("a_pushdown", "référence : pushdown automatique", "S2", lambda: R.s2(trajets()))


def technique_b():
    """b) Index MongoDB sur les champs filtrés par S1."""
    filtre = {"depart": {"$gte": datetime(2024, 2, 14), "$lt": datetime(2024, 2, 15)},
              "passagers": {"$gt": 4}}
    variantes = {"référence : aucun index": None,
                 "index simple (depart)": [("depart", 1)],
                 "index composé (depart, passagers)": [("depart", 1), ("passagers", 1)]}
    for nom, index in variantes.items():
        collection.drop_indexes()
        if index:
            collection.create_index(index)
        plan = collection.find(filtre).explain()
        infos = {"parcours_mongodb": "IXSCAN" if "IXSCAN" in str(plan["queryPlanner"]) else "COLLSCAN",
                 "documents_examines_mongodb": plan["executionStats"]["totalDocsExamined"]}
        mesurer("b_index", nom, "S1", lambda: R.s1(trajets()), infos=infos)
    collection.drop_indexes()


def _normaliser(lignes):
    """Transforme un résultat .collect() en une forme comparable, indépendante
    de l'ordre des lignes (l'ordre des partitions ne doit pas changer le fond)."""
    return sorted(tuple(sorted(r.asDict().items())) for r in lignes)


def _verificateur(etat_reference, nom_requete):
    """Compare chaque variante à la première exécutée (la référence). Lève une
    erreur si le partitionneur change le résultat logique, pas seulement la
    performance — exigence du point 5 du protocole (mêmes résultats)."""
    def verifier(variante, retour):
        resultat = _normaliser(retour)
        if etat_reference["valeur"] is None:
            etat_reference["valeur"] = resultat
            etat_reference["variante"] = variante
        elif resultat != etat_reference["valeur"]:
            raise AssertionError(
                f"{nom_requete} : résultat différent pour la variante « {variante} » "
                f"par rapport à « {etat_reference['variante']} ». Le partitionneur "
                "modifie le résultat logique, pas seulement la performance.")
    return verifier


def technique_c():
    """c) Partitionneur du connecteur et taille des partitions.
    Dix variantes : la référence (aucune option, comportement par défaut du
    connecteur) puis les trois partitionneurs déclinés à 32/64/128 Mo. La
    variante « AutoBucketPartitioner 64 Mo (explicite) » sert de témoin : elle
    doit se comporter comme la référence, qui laisse le connecteur choisir
    lui-même ce même partitionneur par défaut.

    Filtre optionnel pour exécuter un sous-ensemble (test préliminaire ou
    relance manuelle d'un seul scénario), sans toucher au code :
      TECHNIQUE_C_FILTRE="référence,32 Mo" docker compose exec spark python -u banc_mesure.py c
    Ne conserve que les variantes dont le nom contient au moins un des
    fragments (insensible à la casse), séparés par des virgules."""
    variantes = dict(_VARIANTES_C)  # copie : source unique de vérité = variantes_c.py

    filtre = os.environ.get("TECHNIQUE_C_FILTRE")
    if filtre:
        fragments = [f.strip().lower() for f in filtre.split(",") if f.strip()]
        variantes = {nom: opts for nom, opts in variantes.items()
                     if any(f in nom.lower() for f in fragments)}
        print(f"TECHNIQUE_C_FILTRE={filtre!r} -> {len(variantes)} variante(s) retenue(s) : "
              f"{list(variantes)}", flush=True)
        if not variantes:
            print("Aucune variante ne correspond au filtre, rien à exécuter.", flush=True)
            return

    total = len(variantes) * 2  # S3 et C1
    compteur = 0
    ref_s3 = {"valeur": None, "variante": None}
    ref_c1 = {"valeur": None, "variante": None}
    for num_variante, (nom, options) in enumerate(variantes.items(), start=1):
        print(f"\n=== Variante {num_variante}/{len(variantes)} : {nom} ===", flush=True)
        partitioner = options.get("partitioner", "défaut connecteur (AutoBucketPartitioner)").rsplit(".", 1)[-1]
        taille = (options.get("partitioner.options.chunkSize")
                  or options.get("partitioner.options.partition.size") or "64 (défaut)")
        print(f"    partitionneur : {partitioner} — taille de partition : {taille} Mo", flush=True)

        partitions = trajets(options).rdd.getNumPartitions()
        infos = {"partitions": partitions}
        print(f"    partitions Spark réellement créées pour cette lecture : {partitions}", flush=True)

        compteur += 1
        print(f"  -- [{compteur}/{total}] requête S3 --", flush=True)
        mesurer("c_partition", nom, "S3", lambda options=options: R.s3(trajets(options)),
                infos=infos, mesurer_taches=True, verifier=_verificateur(ref_s3, "S3"), verbeux=True)

        compteur += 1
        print(f"  -- [{compteur}/{total}] requête C1 --", flush=True)
        mesurer("c_partition", nom, "C1", lambda options=options: R.c1(trajets(options), zones),
                infos=infos, mesurer_taches=True, verifier=_verificateur(ref_c1, "C1"), verbeux=True)


def technique_d():
    """d) Mise en cache du DataFrame réutilisé par C3."""
    for niveau in ["aucun", "MEMORY_ONLY", "MEMORY_AND_DISK"]:
        nom = "référence : aucun cache" if niveau == "aucun" else niveau
        mesurer("d_cache", nom, "C3", lambda: R.c3(trajets(), cache=niveau))


def technique_e():
    """e) Réduction du shuffle : diffusion, nombre de partitions, AQE."""
    variantes = {
        "référence : réglages par défaut": {},
        "sans jointure par diffusion": {"spark.sql.autoBroadcastJoinThreshold": "-1"},
        "sans AQE, 200 partitions de shuffle": {"spark.sql.adaptive.enabled": "false"},
        "sans AQE, 50 partitions de shuffle": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "50"},
        "sans AQE, 8 partitions de shuffle": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "8"},
    }
    for nom, conf in variantes.items():
        mesurer("e_shuffle", nom, "C1", lambda: R.c1(trajets(), zones), conf=conf)
        if "diffusion" not in nom:   # C2 n'a pas de jointure
            mesurer("e_shuffle", nom, "C2", lambda: R.c2(trajets()), conf=conf)


def technique_f():
    """f) Optimisation de l'écriture : taille des lots et écritures non ordonnées."""
    variantes = {
        "référence : lots de 512, ordonnées": {},
        "lots de 2 000": {"maxBatchSize": "2000"},
        "lots de 10 000": {"maxBatchSize": "10000"},
        "lots de 10 000, non ordonnées": {"maxBatchSize": "10000", "ordered": "false"},
    }
    for nom, options in variantes.items():
        mesurer("f_ecriture", nom, "C3", lambda: R.c3(trajets(), ecriture=options))


TECHNIQUES = {"a": technique_a, "b": technique_b, "c": technique_c,
              "d": technique_d, "e": technique_e, "f": technique_f}

for lettre in (sys.argv[1:] or TECHNIQUES):
    TECHNIQUES[lettre]()

# Ajout au fichier de résultats (les colonnes manquantes restent vides)
os.makedirs("resultats", exist_ok=True)
anciennes = list(csv.DictReader(open(FICHIER, encoding="utf-8"))) if os.path.exists(FICHIER) else []
toutes = anciennes + resultats
colonnes = list(dict.fromkeys(cle for ligne in toutes for cle in ligne))
with open(FICHIER, "w", newline="", encoding="utf-8") as f:
    ecrivain = csv.DictWriter(f, fieldnames=colonnes)
    ecrivain.writeheader()
    ecrivain.writerows(toutes)
print(f"{len(resultats)} mesures ajoutées à {FICHIER}")
