"""Exécute UN SEUL scénario de la technique c (un couple requête x variante) :
un échauffement non comptabilisé puis 5 répétitions mesurées. Chaque répétition
est sauvegardée dans resultats/resultats.csv dès sa fin (ajout en fin de
fichier uniquement, jamais de réécriture des lignes existantes). Permet la
reprise : toute répétition déjà présente pour ce scénario est sautée.

La logique de S3 et C1 (requetes.py) n'est pas modifiée : ce script l'appelle
telle quelle, pour la variante choisie.

Usage :
  python -u scenario.py                liste numérotée des variantes
  python -u scenario.py S3 1           S3, variante n°1 (référence)
  python -u scenario.py C1 5           C1, variante n°5

Vérification d'équivalence entre variantes : le résultat de la variante n°1
(référence) est enregistré dans resultats/reference_S3.json (ou _C1.json).
Toute variante suivante est comparée à ce fichier ; lancer donc la référence
avant les autres variantes pour une vérification complète.
"""
import csv
import json
import os
import sys
import time
import urllib.request

import requetes as R
from config import creer_session, lire
from variantes_c import NOMS_ORDONNES, VARIANTES

REPETITIONS = 5
FICHIER = "resultats/resultats.csv"
CHAMPS = ["technique", "variante", "requete", "essai", "temps_s", "documents_lus",
          "octets_lus", "shuffle_lecture_octets", "shuffle_ecriture_octets",
          "taches", "memoire_cache_octets", "duree_tache_max_ms", "partitions"]


def afficher_liste():
    print("Variantes disponibles (index à utiliser comme 2e argument) :")
    for i, nom in enumerate(NOMS_ORDONNES, start=1):
        print(f"  {i:2} : {nom}")
    print("\nUsage : python -u scenario.py S3|C1 <index 1-10>")


if len(sys.argv) != 3 or sys.argv[1] not in ("S3", "C1"):
    afficher_liste()
    sys.exit(0 if len(sys.argv) == 1 else 1)

REQUETE = sys.argv[1]
try:
    INDEX = int(sys.argv[2])
    if not (1 <= INDEX <= len(NOMS_ORDONNES)):
        raise ValueError
except ValueError:
    afficher_liste()
    sys.exit(f"Index invalide : {sys.argv[2]!r}")

NOM_VARIANTE = NOMS_ORDONNES[INDEX - 1]
OPTIONS = VARIANTES[NOM_VARIANTE]
REF_FICHIER = f"resultats/reference_{REQUETE}.json"


def essais_deja_faits():
    """Numéros d'essai (1..5) déjà enregistrés pour CE scénario exact (reprise)."""
    if not os.path.exists(FICHIER):
        return set()
    with open(FICHIER, encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    return {int(l["essai"]) for l in lignes
            if l.get("technique") == "c_partition" and l.get("variante") == NOM_VARIANTE
            and l.get("requete") == REQUETE}


def sauvegarder_ligne(ligne):
    """Ajoute UNE ligne en fin de fichier. N'écrase jamais les lignes existantes."""
    os.makedirs("resultats", exist_ok=True)
    nouveau = not os.path.exists(FICHIER)
    with open(FICHIER, "a", newline="", encoding="utf-8") as f:
        ecrivain = csv.DictWriter(f, fieldnames=CHAMPS)
        if nouveau:
            ecrivain.writeheader()
        ecrivain.writerow({c: ligne.get(c, "") for c in CHAMPS})


def normaliser(lignes):
    """Forme comparable et sérialisable en JSON d'un résultat .collect(),
    indépendante de l'ordre des lignes."""
    return sorted([[k, str(v)] for k, v in sorted(r.asDict().items())] for r in lignes)


print(f"=== Scénario : requête {REQUETE} — variante {INDEX}/10 : « {NOM_VARIANTE} » ===", flush=True)

deja_faits = essais_deja_faits()
if len(deja_faits) >= REPETITIONS:
    print(f"Les {REPETITIONS} répétitions sont déjà enregistrées pour ce scénario. Rien à faire.", flush=True)
    sys.exit(0)
if deja_faits:
    print(f"Reprise : essais déjà enregistrés = {sorted(deja_faits)} -> sautés.", flush=True)

spark = creer_session()
spark.sparkContext.setLogLevel("ERROR")
API = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}"
SCHEMA = lire(spark, "trajets").schema
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True) if REQUETE == "C1" else None


def trajets():
    return lire(spark, "trajets", OPTIONS, SCHEMA)


def executer():
    return R.s3(trajets()) if REQUETE == "S3" else R.c1(trajets(), zones)


def metriques_spark():
    etapes = json.load(urllib.request.urlopen(API + "/stages?status=complete"))
    cles = ["inputRecords", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes", "numTasks"]
    totaux = {cle: sum(e[cle] for e in etapes) for cle in cles}
    totaux["_stage_ids"] = {e["stageId"] for e in etapes}
    return totaux


def duree_tache_max_ms(ids_etapes):
    pire = 0.0
    for sid in ids_etapes:
        try:
            q = json.load(urllib.request.urlopen(f"{API}/stages/{sid}/0/taskSummary?quantiles=1.0"))
            pire = max(pire, max(q.get("executorRunTime") or [0]))
        except Exception:
            pass
    return pire


def memoire_cache():
    return sum(r["memoryUsed"] for r in json.load(urllib.request.urlopen(API + "/storage/rdd")))


partitions = trajets().rdd.getNumPartitions()
partitionneur = OPTIONS.get("partitioner", "défaut connecteur").rsplit(".", 1)[-1]
print(f"partitionneur : {partitionneur} — partitions Spark réellement créées : {partitions}", flush=True)

print(f"échauffement ({REQUETE}, {NOM_VARIANTE})...", end=" ", flush=True)
debut = time.perf_counter()
retour_echauffement = executer()
print(f"terminé en {time.perf_counter() - debut:.1f} s", flush=True)

resultat_echauffement = normaliser(retour_echauffement)
os.makedirs("resultats", exist_ok=True)
if INDEX == 1:
    with open(REF_FICHIER, "w", encoding="utf-8") as f:
        json.dump(resultat_echauffement, f)
    print(f"Résultat de référence enregistré dans {REF_FICHIER}.", flush=True)
elif os.path.exists(REF_FICHIER):
    with open(REF_FICHIER, encoding="utf-8") as f:
        reference = json.load(f)
    if resultat_echauffement == reference:
        print("Équivalence confirmée avec la variante référence.", flush=True)
    else:
        print("ATTENTION : résultat différent de la variante référence — le partitionneur "
              "change le résultat logique, pas seulement la performance.", flush=True)
else:
    print(f"Avertissement : {REF_FICHIER} introuvable. Lance d'abord "
          f"'python -u scenario.py {REQUETE} 1' pour pouvoir vérifier l'équivalence.", flush=True)

for essai in range(1, REPETITIONS + 1):
    if essai in deja_faits:
        print(f"répétition {essai}/{REPETITIONS} : déjà enregistrée, sautée.", flush=True)
        continue
    print(f"répétition {essai}/{REPETITIONS}...", end=" ", flush=True)
    spark.catalog.clearCache()
    avant = metriques_spark()
    debut = time.perf_counter()
    retour = executer()
    duree = time.perf_counter() - debut
    apres = metriques_spark()

    if normaliser(retour) != resultat_echauffement:
        print("ATTENTION : résultat différent de l'échauffement pour cette même variante !", flush=True)

    nouvelles_etapes = apres["_stage_ids"] - avant["_stage_ids"]
    ligne = {"technique": "c_partition", "variante": NOM_VARIANTE, "requete": REQUETE,
             "essai": essai, "temps_s": round(duree, 2),
             "documents_lus": apres["inputRecords"] - avant["inputRecords"],
             "octets_lus": apres["inputBytes"] - avant["inputBytes"],
             "shuffle_lecture_octets": apres["shuffleReadBytes"] - avant["shuffleReadBytes"],
             "shuffle_ecriture_octets": apres["shuffleWriteBytes"] - avant["shuffleWriteBytes"],
             "taches": apres["numTasks"] - avant["numTasks"],
             "duree_tache_max_ms": round(duree_tache_max_ms(nouvelles_etapes), 1),
             "memoire_cache_octets": memoire_cache(),
             "partitions": partitions}
    sauvegarder_ligne(ligne)
    print(f"{duree:.2f} s — sauvegardé dans {FICHIER}.", flush=True)

print(f"Scénario terminé : {REQUETE} / {NOM_VARIANTE}.", flush=True)
spark.stop()
