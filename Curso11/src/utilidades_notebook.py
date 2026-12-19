"""Utilidades para los notebooks: API simulada en segundo plano y consultas rápidas."""
import subprocess
import sys
import time

import pandas as pd
import requests

import etl_hidrodatos as etl

API_DIR = etl.DATOS_DIR / "F3_lecturas_api"


def iniciar_api(modo="normal", puerto=8000, esperar=15):
    """Arranca api_lecturas_mock.py (carpeta F3) como proceso hijo y espera a que responda."""
    p = subprocess.Popen([sys.executable, "api_lecturas_mock.py", "--modo", modo, "--puerto", str(puerto)],
                         cwd=API_DIR, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(esperar * 4):
        try:
            if requests.get(f"http://localhost:{puerto}/salud", timeout=1).ok:
                return p
        except requests.RequestException:
            time.sleep(0.25)
    p.terminate()
    raise RuntimeError(f"La API no arrancó en el puerto {puerto}")


def detener_api(p):
    if p and p.poll() is None:
        p.terminate()
        p.wait(timeout=5)


def sql(consulta, **params):
    return pd.read_sql(etl.text(consulta), etl.engine, params=params or None)


def conteos(*tablas):
    return pd.DataFrame({"tabla": tablas, "filas": [int(sql(f"SELECT COUNT(*) n FROM {t}").n[0]) for t in tablas]})


def airflow_test(fecha="2026-11-01", env_extra=None, timeout=600):
    """Ejecuta `airflow dags test hidrodatos_diario <fecha>` si Airflow está disponible (variable AIRFLOW_BIN o `airflow` en el PATH).
    Devuelve (disponible, salida_resumida). Airflow vive en un entorno aparte (WSL2 o Docker en Windows)."""
    import os, re, shutil
    exe = os.environ.get("AIRFLOW_BIN") or shutil.which("airflow")
    if not exe:
        return False, "Airflow no está instalado en este entorno: instálelo (ver README) para ejecutar el DAG."
    env = {**os.environ, "AIRFLOW__CORE__DAGS_FOLDER": str(etl.RAIZ / "dags"), "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
           **(env_extra or {})}
    r = subprocess.run([exe, "dags", "test", "hidrodatos_diario", fecha], capture_output=True, text=True, env=env, timeout=timeout)
    texto = re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr)
    clave = [l.split(" - ", 1)[-1] for l in texto.splitlines()
             if re.search(r"Marking task as|Marking run|DagRun Finished|upstream_failed|ALERTA|Task failed", l)]
    return True, "\n".join(clave[-14:]) if clave else texto[-1500:]
