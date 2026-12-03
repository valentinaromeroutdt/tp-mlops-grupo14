"""Servicio de recomendaciones (FastAPI + psycopg2).

Lee la tabla `recomendaciones` que carga el pipeline. No escribe nada.

  GET /recommendations/{adv}/{modelo}   recomendaciones vigentes (último día cargado)
  GET /history/{adv}/                   recomendaciones de los últimos 7 días
  GET /stats/                           resumen general
  GET /health                           para el chequeo de salud de ECS
  GET /docs                             documentación interactiva (la arma FastAPI)

Variables de entorno: PG_HOST, PG_PORT, PG_USER, PG_PASSWORD, PG_DATABASE.
"""
import os

import psycopg2
from fastapi import FastAPI, HTTPException

MODELOS_VALIDOS = ("TopCTR", "TopProduct")
DIAS_HISTORIA = 7

app = FastAPI(title="Servicio de recomendaciones AdTech", version="1.0")


def consultar(sql: str, parametros: tuple = ()) -> list:
    """Abre una conexión, corre la consulta y devuelve todas las filas."""
    conexion = psycopg2.connect(
        host=os.environ["PG_HOST"],
        port=os.environ.get("PG_PORT", "5432"),
        user=os.environ.get("PG_USER", "postgres"),
        password=os.environ["PG_PASSWORD"],
        dbname=os.environ.get("PG_DATABASE", "postgres"),
        connect_timeout=5,
    )
    try:
        with conexion.cursor() as cursor:
            cursor.execute(sql, parametros)
            return cursor.fetchall()
    finally:
        conexion.close()


def validar_modelo(nombre: str) -> str:
    for modelo in MODELOS_VALIDOS:
        if modelo.lower() == nombre.lower():
            return modelo
    raise HTTPException(404, f"No existe el modelo '{nombre}'. Usar TopCTR o TopProduct.")


def dia_vigente(adv: str):
    """Último día con recomendaciones para ese advertiser (404 si no hay ninguno)."""
    dia = consultar("SELECT MAX(fecha) FROM recomendaciones WHERE advertiser_id = %s", (adv,))[0][0]
    if dia is None:
        raise HTTPException(404, f"No hay recomendaciones para el advertiser '{adv}'.")
    return dia


@app.get("/")
@app.get("/health")
def health():
    return {"estado": "ok"}


@app.get("/recommendations/{adv}/{modelo}")
def recomendaciones(adv: str, modelo: str):
    modelo = validar_modelo(modelo)
    dia = dia_vigente(adv)
    filas = consultar(
        """SELECT posicion, product_id, puntaje FROM recomendaciones
           WHERE advertiser_id = %s AND modelo = %s AND fecha = %s ORDER BY posicion""",
        (adv, modelo, dia),
    )
    return {
        "advertiser_id": adv,
        "modelo": modelo,
        "fecha": str(dia),
        "productos": [{"posicion": p, "product_id": prod, "puntaje": s} for p, prod, s in filas],
    }


@app.get("/history/{adv}/")
def historia(adv: str):
    ultimo = dia_vigente(adv)
    filas = consultar(
        """SELECT fecha, modelo, product_id FROM recomendaciones
           WHERE advertiser_id = %s AND fecha > %s - %s
           ORDER BY fecha DESC, modelo, posicion""",
        (adv, ultimo, DIAS_HISTORIA),
    )
    dias = {}
    for fecha, modelo, producto in filas:
        dias.setdefault(str(fecha), {m: [] for m in MODELOS_VALIDOS})[modelo].append(producto)
    return {"advertiser_id": adv, "desde": min(dias), "hasta": max(dias), "dias": dias}


@app.get("/stats/")
def estadisticas():
    resumen = consultar(
        """SELECT COUNT(DISTINCT advertiser_id), COUNT(DISTINCT fecha), MIN(fecha), MAX(fecha)
           FROM recomendaciones"""
    )[0]
    advertisers, dias, primero, ultimo = resumen
    if ultimo is None:
        return {"mensaje": "Todavía no hay recomendaciones cargadas."}

    por_modelo = consultar(
        """SELECT modelo, COUNT(*), COUNT(DISTINCT advertiser_id) FROM recomendaciones
           WHERE fecha = %s GROUP BY modelo ORDER BY modelo""",
        (ultimo,),
    )

    # Productos que recomiendan los dos modelos el último día, por advertiser.
    coincidencias = consultar(
        """SELECT advertiser_id, COUNT(*) FROM recomendaciones
           WHERE fecha = %s
           GROUP BY advertiser_id, product_id HAVING COUNT(DISTINCT modelo) = 2""",
        (ultimo,),
    )
    en_ambos = {}
    for adv, _ in coincidencias:
        en_ambos[adv] = en_ambos.get(adv, 0) + 1

    # Variación de TopProduct: en promedio, cuántos productos del top cambian
    # de un día al siguiente, en la última semana.
    variacion = consultar(
        """WITH semana AS (
               SELECT fecha, advertiser_id, product_id FROM recomendaciones
               WHERE modelo = 'TopProduct' AND fecha > %s - %s
           )
           SELECT hoy.advertiser_id, AVG(nuevos) FROM (
               SELECT h.advertiser_id, h.fecha,
                      COUNT(*) FILTER (WHERE a.product_id IS NULL) AS nuevos
               FROM semana h
               LEFT JOIN semana a ON a.advertiser_id = h.advertiser_id
                                 AND a.product_id = h.product_id AND a.fecha = h.fecha - 1
               WHERE h.fecha > (SELECT MIN(fecha) FROM semana)
               GROUP BY h.advertiser_id, h.fecha
           ) hoy
           GROUP BY hoy.advertiser_id ORDER BY 2 DESC, 1 LIMIT 5""",
        (ultimo, DIAS_HISTORIA),
    )

    return {
        "cantidad_advertisers": advertisers,
        "dias_cargados": dias,
        "primer_dia": str(primero),
        "ultimo_dia": str(ultimo),
        "recomendaciones_ultimo_dia": {m: {"filas": n, "advertisers": a} for m, n, a in por_modelo},
        "productos_en_ambos_modelos_ultimo_dia": dict(sorted(en_ambos.items(), key=lambda x: -x[1])),
        "advertisers_que_mas_cambian_topproduct": [
            {"advertiser_id": a, "productos_nuevos_por_dia": round(float(v), 2)} for a, v in variacion
        ],
    }
