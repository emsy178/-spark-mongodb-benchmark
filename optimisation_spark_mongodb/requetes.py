"""Les six requêtes de test.
Question de fond : où et quand se concentrent les trajets anormaux à New York ?
Requêtes simples : S1, S2, S3. Requêtes complexes : C1, C2, C3.
"""
import time

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

from config import BASE

# Variante « sans pushdown » : un filtre écrit avec une fonction (date_format)
# ne peut pas être transmis à MongoDB ; Spark lit alors toute la collection.


def s1(trajets, pushdown=True):
    """S1 (simple) : trajets du 14 février 2024 avec plus de quatre passagers."""
    if pushdown:
        filtre = ((F.col("depart") >= "2024-02-14") & (F.col("depart") < "2024-02-15")
                  & (F.col("passagers") > 4))
    else:
        # Le « + 0 » empêche aussi le filtre sur les passagers d'être transmis
        filtre = ((F.date_format("depart", "yyyy-MM-dd") == "2024-02-14")
                  & ((F.col("passagers") + 0) > 4))
    return trajets.filter(filtre).count()


def s2(trajets, pushdown=True):
    """S2 (simple) : pourboire moyen par mode de paiement en janvier 2024."""
    if pushdown:
        mois = (F.col("depart") >= "2024-01-01") & (F.col("depart") < "2024-02-01")
    else:
        mois = F.date_format("depart", "yyyy-MM") == "2024-01"
    return (trajets.filter(mois)
            .groupBy("paiement").agg(F.avg("pourboire").alias("pourboire_moyen"))
            .collect())


def s3(trajets):
    """S3 (simple) : nombre de trajets par zone de départ."""
    return trajets.groupBy("zone_depart").count().collect()


def c1(trajets, zones):
    """C1 (complexe) : jointure avec la table des zones, puis les 10 couples
    arrondissement et heure les plus chargés."""
    return (trajets.join(zones, trajets.zone_depart == zones.LocationID)
            .groupBy("Borough", F.hour("depart").alias("heure")).count()
            .orderBy(F.desc("count")).limit(10)
            .collect())


def c2(trajets):
    """C2 (complexe) : pour chaque zone, ses trois heures de pointe et la
    variation du tarif moyen d'une semaine à l'autre (fonctions de fenêtrage)."""
    par_heure = trajets.groupBy("zone_depart", F.hour("depart").alias("heure")).count()
    rang = F.rank().over(Window.partitionBy("zone_depart").orderBy(F.desc("count")))
    heures_pointe = par_heure.withColumn("rang", rang).filter("rang <= 3")

    par_semaine = (trajets.groupBy("zone_depart", F.weekofyear("depart").alias("semaine"))
                   .agg(F.avg("tarif").alias("tarif_moyen")))
    precedent = F.lag("tarif_moyen").over(Window.partitionBy("zone_depart").orderBy("semaine"))
    variation = par_semaine.withColumn("variation", F.col("tarif_moyen") - precedent)

    return heures_pointe.collect(), variation.collect()


def c3(trajets, cache="aucun", ecriture=None):
    """C3 (complexe) : détecte les trajets anormaux, calcule deux statistiques,
    puis écrit les anomalies dans MongoDB.
    cache : "aucun", "MEMORY_ONLY" ou "MEMORY_AND_DISK".
    ecriture : options d'écriture du connecteur (maxBatchSize, ordered)."""
    vitesse = F.col("distance_km") / (F.col("duree_min") / 60)
    anomalies = (trajets.filter(F.col("duree_min") > 0)
                 .withColumn("vitesse_kmh", vitesse)
                 .filter((F.col("vitesse_kmh") > 100)
                         | ((F.col("distance_km") == 0) & (F.col("tarif") > 50))))

    if cache != "aucun":
        anomalies = anomalies.persist(getattr(StorageLevel, cache))

    # Le même DataFrame sert trois fois : c'est là que le cache peut aider
    par_zone = anomalies.groupBy("zone_depart").count().collect()
    anomalies.groupBy("paiement").agg(F.avg("tarif")).collect()

    debut = time.perf_counter()
    ecrivain = (anomalies.write.format("mongodb").mode("overwrite")
                .option("database", BASE).option("collection", "anomalies"))
    for cle, valeur in (ecriture or {}).items():
        ecrivain = ecrivain.option(cle, valeur)
    ecrivain.save()
    duree_ecriture = time.perf_counter() - debut

    docs_ecrits = sum(ligne["count"] for ligne in par_zone)
    return {"docs_ecrits": docs_ecrits,
            "debit_ecriture_docs_s": round(docs_ecrits / duree_ecriture)}
