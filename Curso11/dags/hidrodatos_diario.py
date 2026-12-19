"""
DAG hidrodatos_diario · Laboratorio No. 3 (Apache Airflow 2.4 o superior)

Orquesta el pipeline Bronze → Silver → Gold del caso HidroDatos:

    extraer_ordenes ┐
    extraer_activos ├─► validar_calidad ─► cargar_silver ─► construir_gold ─► reporte_calidad
    extraer_api     ┤
    extraer_geo     ┘

Ajustes del equipo respecto al DAG de referencia
    * Se agrega extraer_activos (F2): el catálogo es necesario para la disponibilidad de activos en Gold.
    * El DAG agrega la carpeta ../src al PYTHONPATH (no hace falta copiar etl_hidrodatos.py).
    * execution_timeout de 10 min por tarea (si una tarea se cuelga, falla y alerta).
    * max_active_runs = 1: no se solapan dos ejecuciones sobre las mismas tablas.
    * 3 reintentos con espera exponencial (5, 10, 20 min; máximo 30 min). Para pruebas rápidas: HIDRO_RETRY_DELAY_SEG=2.
    * Toda tarea audita en etl_control.auditoria_ejecucion y registra su linaje; una falla definitiva
      dispara alerta_falla (log + tabla de alertas + Teams/correo si están configurados).
    * El rango de Gold se puede indicar al ejecutar:
      airflow dags trigger hidrodatos_diario --conf '{"desde":"2026-10-01","hasta":"2026-10-31"}'
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from airflow import DAG
from airflow.operators.python import PythonOperator

from etl_hidrodatos import (alerta_falla, cargar_silver, construir_gold, extraer_activos, extraer_api,
                            extraer_geo, extraer_ordenes, reporte_calidad, validar_calidad)

default_args = {
    "owner": "equipo_datos",
    "retries": 3,
    "retry_delay": timedelta(seconds=int(os.environ.get("HIDRO_RETRY_DELAY_SEG", 300))),   # 5 min; en pruebas: HIDRO_RETRY_DELAY_SEG=2
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alerta_falla,
}

with DAG(
    dag_id="hidrodatos_diario",
    start_date=datetime(2026, 11, 1),
    schedule="0 5 * * *",              # todos los días a las 05:00
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["curso11", "etl", "hidrodatos"],
    description="Pipeline Bronze → Silver → Gold del caso HidroDatos",
    doc_md=__doc__,
) as dag:
    tareas = {f.__name__: PythonOperator(task_id=f.__name__, python_callable=f)
              for f in (extraer_ordenes, extraer_activos, extraer_api, extraer_geo,
                        validar_calidad, cargar_silver, construir_gold, reporte_calidad)}

    extracciones = [tareas["extraer_ordenes"], tareas["extraer_activos"], tareas["extraer_api"], tareas["extraer_geo"]]
    extracciones >> tareas["validar_calidad"] >> tareas["cargar_silver"] >> tareas["construir_gold"] >> tareas["reporte_calidad"]
