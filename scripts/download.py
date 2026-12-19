from pathlib import Path
from urllib.request import urlretrieve
p = Path('data'); p.mkdir(exist_ok=True)
for month in (1,2,3):
    name = f'yellow_tripdata_2024-{month:02}.parquet'
    if not (p/name).exists():
        urlretrieve('https://d37ci6vzurychx.cloudfront.net/trip-data/'+name, p/(name+'.part'))
        (p/(name+'.part')).rename(p/name)
name='taxi_zone_lookup.csv'
if not (p/name).exists():
    urlretrieve('https://d37ci6vzurychx.cloudfront.net/misc/'+name,p/(name+'.part'))
    (p/(name+'.part')).rename(p/name)
