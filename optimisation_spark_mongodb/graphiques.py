"""Transforme resultats/resultats.csv en un tableau de médianes et un graphique par technique.

Usage : python graphiques.py
Sorties : resultats/resume_medianes.csv et resultats/<technique>.png
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

mesures = pd.read_csv("resultats/resultats.csv")

# Médiane des cinq essais pour chaque technique, requête et variante
resume = (mesures.drop(columns="essai")
          .groupby(["technique", "requete", "variante"], sort=False)
          .median(numeric_only=True).reset_index())
resume.to_csv("resultats/resume_medianes.csv", index=False)

for technique, groupe in resume.groupby("technique", sort=False):
    ordre = list(dict.fromkeys(groupe["variante"]))       # ordre d'exécution
    tableau = groupe.pivot(index="variante", columns="requete", values="temps_s").reindex(ordre)
    ax = tableau.plot.barh(figsize=(8, 1 + 0.6 * len(ordre)))
    ax.invert_yaxis()                                      # la référence en haut
    ax.set_xlabel("Temps médian sur 5 exécutions (s)")
    ax.set_ylabel("")
    ax.set_title(f"Technique {technique}")
    plt.tight_layout()
    plt.savefig(f"resultats/{technique}.png", dpi=150)
    plt.close()
    print(f"\n{technique}\n{tableau.round(2).to_string()}")
