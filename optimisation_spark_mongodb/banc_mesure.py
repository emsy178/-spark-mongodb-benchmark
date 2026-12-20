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
    """Totaux de toutes les étapes Spark terminées, lus dans l'API de Spark UI."""
    etapes = json.load(urllib.request.urlopen(API + "/stages?status=complete"))
    cles = ["inputRecords", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes", "numTasks"]
    return {cle: sum(etape[cle] for etape in etapes) for cle in cles}


def memoire_cache():
    """Mémoire occupée par les DataFrames en cache (onglet Storage)."""
    return sum(rdd["memoryUsed"] for rdd in json.load(urllib.request.urlopen(API + "/storage/rdd")))


def mesurer(technique, variante, requete, fonction, conf=None, infos=None):
    """Une exécution d'échauffement, puis REPETITIONS exécutions mesurées."""
    for cle, valeur in (conf or {}).items():
        spark.conf.set(cle, valeur)
    fonction()
    temps = []
    for essai in range(1, REPETITIONS + 1):
        spark.catalog.clearCache()
        avant = metriques_spark()
        debut = time.perf_counter()
        retour = fonction()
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
        ligne.update(infos or {})
        if isinstance(retour, dict):
            ligne.update(retour)
        resultats.append(ligne)
        temps.append(duree)
    for cle in (conf or {}):
        spark.conf.unset(cle)
    print(f"{technique:12} {requete:3} {variante:40} médiane {statistics.median(temps):7.2f} s")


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
