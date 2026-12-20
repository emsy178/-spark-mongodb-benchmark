"""Résumé dédié à la technique c (partitionnement) : médiane, minimum et maximum
sur les 5 essais de chaque variante, sans toucher à graphiques.py (qui ne calcule
que la médiane pour toutes les techniques).

Usage : python resume_technique_c.py
Sortie : resultats/resume_technique_c.csv
"""
import pandas as pd

mesures = pd.read_csv("resultats/resultats.csv")
mesures = mesures[mesures["technique"] == "c_partition"]

resume = (mesures.groupby(["requete", "variante"], sort=False)["temps_s"]
          .agg(mediane_s="median", min_s="min", max_s="max", n="count")
          .reset_index())

colonnes_stables = ["requete", "variante", "partitions", "taches", "duree_tache_max_ms",
                     "documents_lus", "shuffle_lecture_octets", "shuffle_ecriture_octets"]
autres = (mesures.groupby(["requete", "variante"], sort=False)[
    [c for c in colonnes_stables if c not in ("requete", "variante")]].median(numeric_only=True)
    .reset_index())

resume = resume.merge(autres, on=["requete", "variante"], how="left")
resume.to_csv("resultats/resume_technique_c.csv", index=False)
print(resume.round(2).to_string(index=False))
