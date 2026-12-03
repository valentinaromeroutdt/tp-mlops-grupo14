"""Chequeo de los modelos sin AWS (solo hace falta pandas).

Desde la raíz del proyecto:
    py scripts/generar_datos.py
    py pruebas/probar_modelos.py

Recorre todos los días de los datos, aplica el filtro y los dos modelos, y
verifica que los resultados cumplan lo que pide el enunciado.
"""
import sys
from pathlib import Path

import pandas as pd

PROYECTO = Path(__file__).resolve().parent.parent
sys.path.append(str(PROYECTO / "pipeline"))
from tareas import CANTIDAD, filtrar_dia_y_activos, modelo_top_ctr, modelo_top_product  # noqa: E402

DATOS = PROYECTO / "datos"
if not (DATOS / "ads_views").exists():
    sys.exit("No encuentro los datos. Primero corré: py scripts/generar_datos.py")

activos = pd.read_csv(DATOS / "advertiser_ids", dtype=str)["advertiser_id"]
vistas = pd.read_csv(DATOS / "product_views", dtype=str)
eventos = pd.read_csv(DATOS / "ads_views", dtype=str)

errores = []


def chequear(condicion: bool, descripcion: str) -> None:
    if not condicion:
        errores.append(descripcion)


chequear(activos.nunique() == 20, "tendría que haber 20 advertisers activos")
chequear(vistas["advertiser_id"].nunique() == 25, "en los logs tendría que haber 25 advertisers (5 inactivos)")

dias = sorted(vistas["date"].unique())
filas_ctr = []
for dia in dias:
    v = filtrar_dia_y_activos(vistas, activos, dia)
    e = filtrar_dia_y_activos(eventos, activos, dia)
    chequear(v["date"].eq(dia).all() and v["advertiser_id"].isin(activos).all(), f"{dia}: filtro de vistas")
    chequear(e["date"].eq(dia).all() and e["advertiser_id"].isin(activos).all(), f"{dia}: filtro de eventos")

    tp = modelo_top_product(v)
    chequear(tp.groupby("advertiser_id").size().le(CANTIDAD).all(), f"{dia}: TopProduct con más de {CANTIDAD}")
    mas_visto = v.value_counts(["advertiser_id", "product_id"]).groupby("advertiser_id").max()
    primeros = tp[tp["posicion"] == 1].set_index("advertiser_id")["puntaje"]
    chequear(primeros.sort_index().tolist() == mas_visto.sort_index().tolist(), f"{dia}: el 1° de TopProduct no es el más visto")

    tc = modelo_top_ctr(e)
    filas_ctr.append(len(tc))
    chequear(tc.groupby("advertiser_id").size().le(CANTIDAD).all(), f"{dia}: TopCTR con más de {CANTIDAD}")
    chequear(tc["puntaje"].between(0, 1, inclusive="right").all(), f"{dia}: CTR fuera de (0, 1]")
    chequear(tc.groupby("advertiser_id")["puntaje"].is_monotonic_decreasing.all(), f"{dia}: TopCTR mal ordenado")

if errores:
    print("FALLÓ:")
    for e in errores:
        print("  -", e)
    sys.exit(1)

print(f"Todo bien: {len(dias)} días chequeados ({dias[0]} a {dias[-1]}).")
print(f"TopProduct: {CANTIDAD} productos por advertiser y día.")
print(f"TopCTR: entre {min(filas_ctr)} y {max(filas_ctr)} filas por día (hay pocos clicks).")

ejemplo = dias[5]
adv = sorted(activos)[0]
print(f"\nTopProduct de {adv} el {ejemplo} (5 primeros):")
print(modelo_top_product(filtrar_dia_y_activos(vistas, activos, ejemplo))
      .query("advertiser_id == @adv").head().to_string(index=False))
print(f"\nTopCTR el {ejemplo} (5 primeras filas):")
print(modelo_top_ctr(filtrar_dia_y_activos(eventos, activos, ejemplo)).head().to_string(index=False))
