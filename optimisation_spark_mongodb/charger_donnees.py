"""Télécharge les trajets des taxis jaunes de New York, les nettoie et les charge
dans la collection MongoDB `trajets`.

Usage : python charger_donnees.py
Pour un poste avec peu de mémoire, garder un seul mois dans MOIS.
"""
import os
import urllib.request
from functools import reduce

from pymongo import MongoClient
from pyspark.sql import functions as F

from config import BASE, MONGO_URI, creer_session

MOIS = ["2024-01", "2024-02", "2024-03"]
#MOIS = ["2024-01"]
URL_TRAJETS = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{}.parquet"
URL_ZONES = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
DOSSIER = "data"


def telecharger(url, fichier):
    if not os.path.exists(fichier):
        print("Téléchargement de", url)
        urllib.request.urlretrieve(url, fichier)


# 1. Téléchargement (une seule fois)
os.makedirs(DOSSIER, exist_ok=True)
for mois in MOIS:
    telecharger(URL_TRAJETS.format(mois), f"{DOSSIER}/yellow_tripdata_{mois}.parquet")
telecharger(URL_ZONES, f"{DOSSIER}/taxi_zone_lookup.csv")

# 2. Nettoyage : champs utiles, noms en français, distance en km
spark = creer_session()
morceaux = []
for mois in MOIS:
    brut = spark.read.parquet(f"{DOSSIER}/yellow_tripdata_{mois}.parquet")
    propre = brut.select(
        F.col("tpep_pickup_datetime").cast("timestamp").alias("depart"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("arrivee"),
        F.col("passenger_count").cast("int").alias("passagers"),
        F.round(F.col("trip_distance") * 1.609, 2).alias("distance_km"),
        F.col("PULocationID").cast("int").alias("zone_depart"),
        F.col("DOLocationID").cast("int").alias("zone_arrivee"),
        F.col("payment_type").cast("int").alias("paiement"),
        F.col("fare_amount").cast("double").alias("tarif"),
        F.col("tip_amount").cast("double").alias("pourboire"),
    )
    # On garde les trajets du bon mois dont l'arrivée suit le départ
    propre = propre.filter((F.date_format("depart", "yyyy-MM") == mois)
                           & (F.col("arrivee") > F.col("depart")))
    morceaux.append(propre)

trajets = reduce(lambda a, b: a.unionByName(b), morceaux)
trajets = trajets.withColumn(
    "duree_min",
    F.round((F.unix_timestamp("arrivee") - F.unix_timestamp("depart")) / 60, 1))

# 3. Écriture dans MongoDB (remplace la collection si elle existe)
(trajets.write.format("mongodb").mode("overwrite")
 .option("database", BASE).option("collection", "trajets").save())

total = MongoClient(MONGO_URI)[BASE]["trajets"].estimated_document_count()
print(f"Chargement terminé : {total} trajets dans {BASE}.trajets")
