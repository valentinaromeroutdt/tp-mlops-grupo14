"""DAG de Airflow "recomendaciones_adtech".

Se ejecuta todas las noches a las 00:00 de Argentina (03:00 UTC). Cada
ejecución procesa el día completo anterior: la de la noche del 20/11 genera
las recomendaciones con los datos del 19/11.

Orden de las tareas:

    FiltrarDatos ──> TopCTR ──────┐
                 └─> TopProduct ──┴──> DBWriting

(Los nombres de las tareas son los del enunciado.)

Para volver a procesar un día a mano: "Trigger DAG" con {"dia": "2026-11-19"}.
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

sys.path.append(str(Path(__file__).parent))
import tareas  # noqa: E402


def dia_a_procesar() -> str:
    contexto = get_current_context()
    parametros = contexto["dag_run"].conf or {}
    if parametros.get("dia"):
        return parametros["dia"]
    ayer = contexto["logical_date"] - timedelta(days=1)
    return ayer.strftime("%Y-%m-%d")


@dag(
    dag_id="recomendaciones_adtech",
    schedule="0 3 * * *",
    start_date=datetime(2026, 11, 16),  # la primera corrida procesa el 15/11, el primer día con datos
    catchup=True,         # al activarlo procesa también los días anteriores
    max_active_runs=1,    # un día por vez, para no quedarse sin memoria
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["mlops", "adtech"],
)
def recomendaciones_adtech():

    @task(task_id="FiltrarDatos")
    def filtrar_logs():
        dia = dia_a_procesar()
        print(f"Día a procesar: {dia}")
        tareas.paso_filtrar(dia)

    @task(task_id="TopCTR")
    def top_ctr():
        tareas.paso_top_ctr(dia_a_procesar())

    @task(task_id="TopProduct")
    def top_product():
        tareas.paso_top_product(dia_a_procesar())

    @task(task_id="DBWriting")
    def cargar_en_postgres():
        tareas.paso_cargar_db(dia_a_procesar())

    filtrar = filtrar_logs()
    carga = cargar_en_postgres()
    filtrar >> [top_ctr(), top_product()] >> carga


recomendaciones_adtech()
