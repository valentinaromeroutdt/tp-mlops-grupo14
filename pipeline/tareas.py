"""Tareas del pipeline de recomendaciones.

Hay dos tipos de funciones:
  1. Modelos (funciones puras): reciben DataFrames y devuelven DataFrames.
     No usan S3 ni la base, así que se prueban en cualquier compu
     (ver pruebas/probar_modelos.py).
  2. Pasos del pipeline (paso_*): son los que llama Airflow. Leen de S3,
     usan los modelos y guardan el resultado en S3 o en la base.

Configuración (variables de entorno):
  BUCKET         nombre del bucket de S3
  AWS_REGION     región de AWS (por defecto us-east-2)
  PG_HOST, PG_PORT, PG_USER, PG_PASSWORD, PG_DATABASE   datos de RDS
  CARPETA_LOCAL  (solo para pruebas) si no hay BUCKET, se usa esta carpeta
                 de la compu en vez de S3, con las mismas subcarpetas.

Organización del bucket:
  entrada/advertiser_ids, entrada/product_views, entrada/ads_views  (se suben a mano)
  filtrados/fecha=<AAAA-MM-DD>/product_views.csv y ads_views.csv
  modelos/fecha=<AAAA-MM-DD>/top_product.csv y top_ctr.csv
"""
import io
import logging
import os
from pathlib import Path

import pandas as pd

logger = logging.getLogger("recomendaciones")

CANTIDAD = 20  # máximo de productos recomendados por advertiser y modelo

# TopCTR: si es True, solo se recomiendan productos que tuvieron al menos un
# click ese día. Como hay ~1% de clicks, casi todos los productos tienen CTR 0
# y ordenarlos entre sí no tendría sentido. Si es False, se completa hasta 20
# con productos sin clicks (ordenados por impresiones).
SOLO_CON_CLICKS = True


# ===========================================================================
# 1. Modelos
# ===========================================================================

def filtrar_dia_y_activos(logs: pd.DataFrame, activos, dia: str) -> pd.DataFrame:
    """Devuelve solo las líneas del día `dia` cuyo advertiser está activo."""
    es_del_dia = logs["date"] == dia
    es_activo = logs["advertiser_id"].isin(set(activos))
    return logs[es_del_dia & es_activo].reset_index(drop=True)


def _rankear(tabla: pd.DataFrame, de_mayor_a_menor: list, columnas: list) -> pd.DataFrame:
    """Dentro de cada advertiser ordena de mayor a menor por las columnas
    indicadas (y por product_id para desempatar), numera 1, 2, 3... y se queda
    con los primeros CANTIDAD."""
    orden = ["advertiser_id"] + de_mayor_a_menor + ["product_id"]
    ascendente = [True] + [False] * len(de_mayor_a_menor) + [True]
    tabla = tabla.sort_values(orden, ascending=ascendente)
    tabla["posicion"] = tabla.groupby("advertiser_id").cumcount() + 1
    return tabla[tabla["posicion"] <= CANTIDAD][columnas].reset_index(drop=True)


def modelo_top_product(vistas: pd.DataFrame) -> pd.DataFrame:
    """TopProduct: los productos más vistos en la web de cada advertiser.

    Columnas de salida: advertiser_id, posicion, product_id, puntaje (= vistas).
    """
    columnas = ["advertiser_id", "posicion", "product_id", "puntaje"]
    if vistas.empty:
        return pd.DataFrame(columns=columnas)
    conteo = vistas.value_counts(["advertiser_id", "product_id"]).rename("puntaje").reset_index()
    # Ante empates en vistas, se ordena por product_id para que siempre dé igual.
    return _rankear(conteo, ["puntaje"], columnas)


def modelo_top_ctr(eventos: pd.DataFrame, solo_con_clicks: bool = SOLO_CON_CLICKS) -> pd.DataFrame:
    """TopCTR: los productos con mejor click-through-rate de cada advertiser.

    CTR = clicks / impresiones. En los datos de prueba los clicks y las
    impresiones se generan por separado, así que puede haber un click sin
    impresión. Como un click implica que el ad se vio, contamos como
    impresiones el máximo entre impresiones y clicks: el CTR queda entre 0 y 1.

    Columnas de salida: advertiser_id, posicion, product_id, puntaje (= CTR),
    clicks, impresiones.
    """
    columnas = ["advertiser_id", "posicion", "product_id", "puntaje", "clicks", "impresiones"]
    if eventos.empty:
        return pd.DataFrame(columns=columnas)
    tabla = pd.crosstab([eventos["advertiser_id"], eventos["product_id"]], eventos["type"])
    tabla = tabla.reindex(columns=["click", "impression"], fill_value=0)
    tabla = tabla.rename(columns={"click": "clicks", "impression": "impresiones"}).reset_index()
    tabla["impresiones"] = tabla[["impresiones", "clicks"]].max(axis=1)
    tabla["puntaje"] = tabla["clicks"] / tabla["impresiones"].where(tabla["impresiones"] > 0, 1)
    if solo_con_clicks:
        tabla = tabla[tabla["clicks"] > 0]
    # Desempate: más clicks, después más impresiones, después product_id.
    return _rankear(tabla, ["puntaje", "clicks", "impresiones"], columnas)


# ===========================================================================
# Almacenamiento: S3 (o una carpeta local para pruebas)
# ===========================================================================

def _usa_s3() -> bool:
    return bool(os.environ.get("BUCKET"))


def _ruta_local(clave: str) -> Path:
    return Path(os.environ.get("CARPETA_LOCAL", "salida_local")) / clave


def _cliente_s3():
    import boto3
    return boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-2"))


def leer(clave: str) -> pd.DataFrame:
    if _usa_s3():
        respuesta = _cliente_s3().get_object(Bucket=os.environ["BUCKET"], Key=clave)
        return pd.read_csv(respuesta["Body"], dtype=str)
    return pd.read_csv(_ruta_local(clave), dtype=str)


def guardar(df: pd.DataFrame, clave: str) -> None:
    if _usa_s3():
        contenido = io.StringIO()
        df.to_csv(contenido, index=False)
        _cliente_s3().put_object(Bucket=os.environ["BUCKET"], Key=clave,
                                 Body=contenido.getvalue().encode("utf-8"))
        destino = f"s3://{os.environ['BUCKET']}/{clave}"
    else:
        ruta = _ruta_local(clave)
        ruta.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(ruta, index=False)
        destino = str(ruta)
    logger.info("Guardado %s (%d filas)", destino, len(df))


# ===========================================================================
# Base de datos (PostgreSQL en RDS, con psycopg2)
# ===========================================================================

def conexion_postgres():
    import psycopg2
    return psycopg2.connect(
        host=os.environ["PG_HOST"],
        port=os.environ.get("PG_PORT", "5432"),
        user=os.environ.get("PG_USER", "postgres"),
        password=os.environ["PG_PASSWORD"],
        dbname=os.environ.get("PG_DATABASE", "postgres"),
        connect_timeout=10,
    )


ESQUEMA = """
CREATE TABLE IF NOT EXISTS recomendaciones (
    fecha          DATE             NOT NULL,
    advertiser_id  VARCHAR(50)      NOT NULL,
    modelo         VARCHAR(20)      NOT NULL,
    posicion       SMALLINT         NOT NULL,
    product_id     VARCHAR(50)      NOT NULL,
    puntaje        DOUBLE PRECISION NOT NULL,
    cargado_en     TIMESTAMP        NOT NULL DEFAULT NOW(),
    PRIMARY KEY (fecha, advertiser_id, modelo, posicion)
);
CREATE INDEX IF NOT EXISTS recomendaciones_por_advertiser
    ON recomendaciones (advertiser_id, fecha);
"""


def cargar_recomendaciones(dia: str, resultados: dict) -> int:
    """Guarda en la tabla `recomendaciones` los resultados de los modelos.

    `resultados` es {"TopProduct": DataFrame, "TopCTR": DataFrame}.
    Antes de insertar borra lo que hubiera de ese día: si el pipeline se corre
    dos veces para el mismo día, no quedan filas repetidas.
    """
    from psycopg2.extras import execute_values

    filas = [
        (dia, fila.advertiser_id, modelo, int(fila.posicion), fila.product_id, float(fila.puntaje))
        for modelo, df in resultados.items()
        for fila in df.itertuples(index=False)
    ]
    conexion = conexion_postgres()
    try:
        with conexion, conexion.cursor() as cursor:
            cursor.execute(ESQUEMA)
            cursor.execute("DELETE FROM recomendaciones WHERE fecha = %s", (dia,))
            if filas:
                execute_values(
                    cursor,
                    "INSERT INTO recomendaciones (fecha, advertiser_id, modelo, posicion, product_id, puntaje) VALUES %s",
                    filas,
                )
    finally:
        conexion.close()
    return len(filas)


# ===========================================================================
# 2. Pasos del pipeline (los llama Airflow con el día a procesar, AAAA-MM-DD)
# ===========================================================================

def paso_filtrar(dia: str) -> None:
    activos = leer("entrada/advertiser_ids")["advertiser_id"]
    for log in ("product_views", "ads_views"):
        filtrado = filtrar_dia_y_activos(leer(f"entrada/{log}"), activos, dia)
        guardar(filtrado, f"filtrados/fecha={dia}/{log}.csv")


def paso_top_product(dia: str) -> None:
    vistas = leer(f"filtrados/fecha={dia}/product_views.csv")
    guardar(modelo_top_product(vistas), f"modelos/fecha={dia}/top_product.csv")


def paso_top_ctr(dia: str) -> None:
    eventos = leer(f"filtrados/fecha={dia}/ads_views.csv")
    guardar(modelo_top_ctr(eventos), f"modelos/fecha={dia}/top_ctr.csv")


def paso_cargar_db(dia: str) -> None:
    resultados = {
        "TopProduct": leer(f"modelos/fecha={dia}/top_product.csv"),
        "TopCTR": leer(f"modelos/fecha={dia}/top_ctr.csv"),
    }
    cantidad = cargar_recomendaciones(dia, resultados)
    logger.info("Día %s: %d recomendaciones cargadas en Postgres", dia, cantidad)
