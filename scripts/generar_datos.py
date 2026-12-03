"""Genera los datos de prueba (mismo código y semilla que GenerateTPData.ipynb).

Crea la carpeta datos/ en la raíz del proyecto con tres archivos CSV sin extensión:
  - advertiser_ids : los 20 advertisers activos
  - product_views  : 100.000 vistas de productos (advertiser_id, product_id, date)
  - ads_views      : 100.000 eventos de ads (advertiser_id, product_id, type, date)

Uso (desde la raíz del proyecto):  py scripts/generar_datos.py
"""
import random
import string
from pathlib import Path

import pandas as pd

CARPETA = Path(__file__).resolve().parent.parent / 'datos'
CARPETA.mkdir(exist_ok=True)

random.seed(4)

# 20 advertisers activos y 5 inactivos (los inactivos aparecen en los logs
# pero NO en advertiser_ids: el pipeline los tiene que filtrar).
active_advertisers = [''.join(random.choices(string.ascii_uppercase + string.digits, k=20)) for _ in range(20)]
inactive_advertisers = [''.join(random.choices(string.ascii_uppercase + string.digits, k=20)) for _ in range(5)]
all_advertisers = active_advertisers + inactive_advertisers

pd.DataFrame(active_advertisers, columns=['advertiser_id']).to_csv(CARPETA / 'advertiser_ids', index=False)

# Catálogo de 100 productos por advertiser
advertisers_catalogs = {}
for advertiser in all_advertisers:
    advertisers_catalogs[advertiser] = [''.join(random.choices(string.ascii_lowercase + string.digits, k=6)) for _ in range(100)]

possible_dates = [f'2026-11-{day:02d}' for day in range(15, 31)] + [f'2026-12-{day:02d}' for day in range(1, 20)]

# Vistas de productos en la web de cada advertiser
product_views = [[advertiser := random.choice(all_advertisers),
                  random.choice(advertisers_catalogs[advertiser]),
                  random.choice(possible_dates)] for _ in range(100_000)]
df_product_views = pd.DataFrame(product_views, columns=['advertiser_id', 'product_id', 'date'])
df_product_views = df_product_views.sort_values('date').reset_index(drop=True)
df_product_views.to_csv(CARPETA / 'product_views', index=False)

# Eventos de ads: 99% impressions, 1% clicks
ads_views = [[advertiser := random.choice(all_advertisers),
              random.choice(advertisers_catalogs[advertiser]),
              random.choices(['impression', 'click'], weights=[99, 1])[0],
              random.choice(possible_dates)] for _ in range(100_000)]
df_ads_views = pd.DataFrame(ads_views, columns=['advertiser_id', 'product_id', 'type', 'date'])
df_ads_views = df_ads_views.sort_values('date').reset_index(drop=True)
df_ads_views.to_csv(CARPETA / 'ads_views', index=False)

print(f"Datos generados en {CARPETA}: advertiser_ids, product_views, ads_views")
