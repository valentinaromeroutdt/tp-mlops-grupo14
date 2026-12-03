# Recomendaciones AdTech: TP final de MLOps 2026 (grupo 14)

Cada noche, un pipeline en **Airflow** (corriendo en **EC2**) lee los logs de
**S3**, calcula dos rankings de productos por advertiser (**TopCTR** y
**TopProduct**) y los guarda en **PostgreSQL (RDS)**. Durante el día, una API
**FastAPI** empaquetada con **Docker** y publicada en **ECS Express Mode**
devuelve esas recomendaciones ya calculadas.

```
            ┌──────────── cada noche ────────────┐          ┌──── todo el día ────┐
S3 entrada/ ─> FiltrarDatos ─> TopCTR ─────┐                                      
                           └─> TopProduct ─┴─> DBWriting ─> RDS ─> API (ECS) ─> cliente
```

## Contenido

```
pipeline/
  tareas.py               modelos + lectura/escritura en S3 + carga en Postgres
  dag_recomendaciones.py  DAG de Airflow (orden de las tareas y horario)
  requirements.txt        dependencias del pipeline (además de Airflow)
servicio_api/
  app.py                  API FastAPI
  Dockerfile              imagen de la API
  requirements.txt
scripts/
  generar_datos.py        genera los datos de prueba (mismo código que el notebook de la cátedra)
pruebas/
  probar_modelos.py       verifica los modelos en la compu, sin AWS
```

## Probar en la compu

Windows (PowerShell, parada en la carpeta del proyecto):

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install pandas
py scripts/generar_datos.py
py pruebas/probar_modelos.py
```

Tiene que terminar con `Todo bien: 35 días chequeados`. Los datos quedan en
`datos/`, que no se sube al repositorio.

## Variables de entorno

Ninguna contraseña está en el código.

| Variable | Usada por | Valor |
|---|---|---|
| `BUCKET` | pipeline | nombre del bucket de S3 |
| `AWS_REGION` | pipeline | región (por defecto `us-east-2`) |
| `PG_HOST` | pipeline y API | endpoint de RDS |
| `PG_PORT` | pipeline y API | por defecto `5432` |
| `PG_USER` | pipeline y API | por defecto `postgres` |
| `PG_PASSWORD` | pipeline y API | contraseña de RDS |
| `PG_DATABASE` | pipeline y API | por defecto `postgres` |

## Pipeline

**Bucket de S3**

```
entrada/advertiser_ids                     ┐
entrada/product_views                      ├ se suben a mano (salen de generar_datos.py)
entrada/ads_views                          ┘
filtrados/fecha=AAAA-MM-DD/product_views.csv   salida de FiltrarDatos
filtrados/fecha=AAAA-MM-DD/ads_views.csv
modelos/fecha=AAAA-MM-DD/top_product.csv       salida de TopProduct
modelos/fecha=AAAA-MM-DD/top_ctr.csv           salida de TopCTR
```

**DAG `recomendaciones_adtech`**: corre a las 03:00 UTC (medianoche en
Argentina) y procesa el día anterior completo. Tiene `catchup=True` desde el
16/11/2026: al activarlo, procesa uno por uno todos los días desde el 15/11.
Para reprocesar un día: *Trigger DAG* con `{"dia": "2026-11-19"}`.

En la EC2, los archivos de `pipeline/` se copian a `~/airflow/dags/`.
Airflow tiene que arrancar con las variables de entorno cargadas.

**Tabla `recomendaciones`** (la crea DBWriting si no existe)

| Columna | Descripción |
|---|---|
| `fecha` | día de los datos usados |
| `advertiser_id` | advertiser |
| `modelo` | `TopCTR` o `TopProduct` |
| `posicion` | 1 a 20 |
| `product_id` | producto recomendado |
| `puntaje` | vistas (TopProduct) o CTR (TopCTR) |
| `cargado_en` | momento de la carga |

## API

| Endpoint | Respuesta |
|---|---|
| `/recommendations/{adv}/{modelo}` | recomendaciones del último día cargado para ese advertiser; el modelo acepta mayúsculas o minúsculas |
| `/history/{adv}/` | productos recomendados por cada modelo en los últimos 7 días cargados |
| `/stats/` | cantidad de advertisers y días, filas por modelo, coincidencias entre modelos y los 5 advertisers cuyo TopProduct más cambia día a día |
| `/health` y `/` | `{"estado": "ok"}`, para el health check de ECS |
| `/docs` | documentación interactiva |

Un advertiser o modelo inexistente devuelve 404.

**Docker**: la imagen escucha en el puerto **8000**. En ECS Express Mode hay
que poner *container port* 8000 y *health check path* `/health`, y cargar las
variables `PG_*`.

```bash
cd servicio_api
docker build --platform linux/amd64 -t recomendaciones-api .
docker run -p 8000:8000 -e PG_HOST=... -e PG_PASSWORD=... recomendaciones-api
```

## Decisiones de diseño

- **Fecha procesada.** La corrida de cada noche usa los datos del día que
  terminó. Las recomendaciones se guardan con la fecha de esos datos.
- **Recomendaciones "del día".** La API devuelve las del último día cargado
  para el advertiser.
- **CTR.** clicks / impresiones. En los datos de prueba los clicks e
  impresiones son eventos independientes y puede haber un click sin
  impresión. Como un click implica que el anuncio se vio, se toma
  `impresiones = max(impresiones, clicks)` y el CTR queda entre 0 y 1.
  Desempate: más clicks, después más impresiones, después `product_id`.
- **TopCTR solo con productos clickeados** (`SOLO_CON_CLICKS = True`). Con ~1%
  de clicks, cada día hay entre 13 y 33 productos con algún click en total.
  El enunciado permite "20 o menos". Un advertiser sin clicks ese día queda
  con lista vacía.
- **Recargas sin duplicados.** DBWriting borra las filas de la fecha antes de
  insertar.
- **Conexiones.** Se usa psycopg2 tanto para escribir (pipeline) como para leer
  (API), como pide el enunciado.
