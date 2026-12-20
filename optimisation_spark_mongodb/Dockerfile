# Image du conteneur Spark : Python, Java (requis par Spark) et les bibliothèques du projet.
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3 pymongo pandas matplotlib

WORKDIR /app
