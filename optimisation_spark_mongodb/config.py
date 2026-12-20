"""Paramètres communs : connexion à MongoDB, session Spark et lecture d'une collection."""
import os
from pyspark.sql import SparkSession

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
BASE = "taxis"
CONNECTEUR = "org.mongodb.spark:mongo-spark-connector_2.12:10.5.0"


def creer_session():
    """Session Spark locale qui utilise tous les cœurs du poste."""
    return (SparkSession.builder
            .appName("Optimisation MongoDB Spark")
            .master("local[*]")
            .config("spark.jars.packages", CONNECTEUR)
            .config("spark.driver.memory", "4g")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.showConsoleProgress", "false")      # pas de barres de progression
            .config("spark.executor.heartbeatInterval", "60s")    # tolère les longues pauses
            .config("spark.network.timeout", "600s")
            .config("spark.mongodb.read.connection.uri", MONGO_URI)
            .config("spark.mongodb.write.connection.uri", MONGO_URI)
            .getOrCreate())


def lire(spark, collection, options=None, schema=None):
    """Lit une collection MongoDB. `options` contient les réglages du connecteur
    (partitionneur, pipeline d'agrégation...)."""
    lecteur = (spark.read.format("mongodb")
               .option("database", BASE)
               .option("collection", collection))
    for cle, valeur in (options or {}).items():
        lecteur = lecteur.option(cle, valeur)
    if schema is not None:
        lecteur = lecteur.schema(schema)
    return lecteur.load()
