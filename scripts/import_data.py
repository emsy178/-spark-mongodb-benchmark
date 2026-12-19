import argparse, csv
from pathlib import Path
import pyarrow.parquet as pq
from pymongo import MongoClient
p=argparse.ArgumentParser(); p.add_argument('--reset',action='store_true'); a=p.parse_args()
c=MongoClient('mongodb://mongo:27017/'); db=c.taxi
files=[Path(f'data/yellow_tripdata_2024-{m:02}.parquet') for m in (1,2,3)]
assert all(f.exists() for f in files) and Path('data/taxi_zone_lookup.csv').exists(), 'Télécharger les données avant import'
if any(db[n].estimated_document_count() for n in ('trips','zones')) and not a.reset:
    raise SystemExit('Données existantes : utiliser --reset uniquement pour réimporter volontairement')
for n in ('trips','zones'): db[n].drop()
for f in files:
    for batch in pq.ParquetFile(f).iter_batches(batch_size=5000):
        db.trips.insert_many(batch.to_pylist(),ordered=False)
    print(f,db.trips.estimated_document_count())
with open('data/taxi_zone_lookup.csv',encoding='utf-8-sig') as f:
    rows=list(csv.DictReader(f))
for row in rows: row['LocationID']=int(row['LocationID'])
db.zones.insert_many(rows)
print('Import terminé',db.trips.count_documents({}),db.zones.count_documents({}))
