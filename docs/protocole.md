# Protocole commun
Une seule machine de mesure, aucun test simultané. Sources taxi.trips et taxi.zones inchangées ; écritures dans une collection de résultats distincte. Restaurer les index secondaires après chaque scénario. Référence : réglages par défaut du connecteur et de Spark SQL, local[4], 4 Go de heap, aucun index secondaire. Les ressources sont provisoires : ajuster avant toute mesure et figer ensuite.

| Technique | Requêtes | Variantes |
|---|---|---|
| Pushdown | S1 S2 | lecture complète, filtres/projections délégués, pipeline compatible |
| Index | S1 | aucun, date, date/passagers (filtre délégué constant) |
| Partitionneur | S3 C1 | AutoBucket, Sample, PaginateBySize ; 32/64/128 Mo si supportés, 256/512 facultatifs |
| Cache | C3 | aucun, cache(), persist mémoire/disque (vérifier niveaux distincts) |
| Shuffle | C1 C2 | broadcast si applicable, 200/50/8 partitions, AQE |
| Écriture | C3 | lots 512/2000/10000, ordered true/false |

Vérifier les options exactes et les plans physiques avant les mesures. Pour une référence sans pushdown, empêcher effectivement la délégation et vérifier le plan ; ne pas supposer que les paramètres par défaut désactivent les optimisations.

S1 : journée précise, plus de quatre passagers. S2 : pourboire moyen par mode de paiement sur un mois. S3 : nombre de trajets par zone de départ. C1 : jointure zones, top 10 arrondissement/heure. C2 : classement heures de pointe et évolution hebdomadaire du tarif. C3 : trajets anormaux et statistiques par zone, écriture MongoDB.

Une variable à la fois ; mêmes résultats logiques, mêmes données, mêmes ressources. Échauffement non compté, cinq mesures, médiane et min/max. Définir précisément les conditions de cache (redémarrer Spark ne vide pas MongoDB). Mesurer une action Spark réelle, pas seulement la construction du DataFrame. Relever partitions, durée maximale de tâche, shuffle lu/écrit, spill, cache, débit d’écriture, explain MongoDB. Les métriques Input du connecteur peuvent être absentes : noter N/D plutôt que zéro. CPU/RAM facultatifs via docker stats. Conserver les journaux Spark et résultats bruts.

Répartition proposée : A S1 S3 C2 ; B S2 C1 C3. Développement parallèle, mesures séquentielles sur le même poste.
