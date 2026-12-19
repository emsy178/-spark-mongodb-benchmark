from pymongo import MongoClient
from pyspark.sql import SparkSession
client = MongoClient('mongodb://mongo:27017/', serverSelectionTimeoutMS=5000)
col = client.benchmark_smoke.test
col.replace_one({'_id': 1}, {'_id': 1, 'value': 42}, upsert=True)
spark = SparkSession.builder.appName('smoke').getOrCreate()
try:
    df = spark.read.format('mongodb').option('database','benchmark_smoke').option('collection','test').load()
    assert df.filter('value = 42').count() == 1
    print('MongoDB + Spark OK')
finally:
    spark.stop()
    client.drop_database('benchmark_smoke')
