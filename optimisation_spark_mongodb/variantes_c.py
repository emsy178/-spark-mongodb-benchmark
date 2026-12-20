"""Définition partagée des 10 variantes de la technique c (partitionneur du
connecteur). Importé par banc_mesure.py (exécution complète) et par
scenario.py (exécution d'un seul scénario à la fois) pour qu'il n'existe
qu'une seule source de vérité. Aucun effet de bord à l'import."""

PREFIXE = "com.mongodb.spark.sql.connector.read.partitioner."

VARIANTES = {
    "référence : aucune option (défaut = AutoBucketPartitioner 64 Mo)": {},

    "AutoBucketPartitioner 32 Mo": {"partitioner": PREFIXE + "AutoBucketPartitioner",
                                     "partitioner.options.chunkSize": "32"},
    "AutoBucketPartitioner 64 Mo (explicite)": {"partitioner": PREFIXE + "AutoBucketPartitioner",
                                                 "partitioner.options.chunkSize": "64"},
    "AutoBucketPartitioner 128 Mo": {"partitioner": PREFIXE + "AutoBucketPartitioner",
                                      "partitioner.options.chunkSize": "128"},

    "SamplePartitioner 32 Mo": {"partitioner": PREFIXE + "SamplePartitioner",
                                 "partitioner.options.partition.size": "32"},
    "SamplePartitioner 64 Mo": {"partitioner": PREFIXE + "SamplePartitioner",
                                 "partitioner.options.partition.size": "64"},
    "SamplePartitioner 128 Mo": {"partitioner": PREFIXE + "SamplePartitioner",
                                  "partitioner.options.partition.size": "128"},

    "PaginateBySizePartitioner 32 Mo": {"partitioner": PREFIXE + "PaginateBySizePartitioner",
                                         "partitioner.options.partition.size": "32"},
    "PaginateBySizePartitioner 64 Mo": {"partitioner": PREFIXE + "PaginateBySizePartitioner",
                                         "partitioner.options.partition.size": "64"},
    "PaginateBySizePartitioner 128 Mo": {"partitioner": PREFIXE + "PaginateBySizePartitioner",
                                          "partitioner.options.partition.size": "128"},
}

# Ordre d'exécution voulu : la référence d'abord, puis les variantes.
NOMS_ORDONNES = list(VARIANTES)
