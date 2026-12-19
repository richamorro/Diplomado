"""
etl_hidrodatos.py · Pipeline Bronze → Silver → Gold del caso HidroDatos (Curso 11)

Versión completada por el equipo a partir del código base del curso. Cubre:
    Laboratorio No. 1 · extracción multifuente, Bronze, Silver idempotente y Gold
    Laboratorio No. 2 · validar_calidad(), cuarentena y reporte de calidad (reglas en validaciones_calidad.py)
    Laboratorio No. 3 · auditoría, linaje, métricas, alertas y funciones listas para el DAG de Airflow

Configuración: copie .env.ejemplo como .env y ajuste PG_URL, API_URL y DATOS_DIR.
Nunca escriba contraseñas en el código ni las suba a Git.
"""
from __future__ import annotations

import functools
import json
import logging
import os
import re
import time
import unicodedata
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from sqlalchemy import create_engine, text

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
except ImportError:
    pass

import validaciones_calidad as vc

RAIZ = Path(__file__).resolve().parents[1]                       # carpeta Curso11/
RECURSOS = RAIZ.parent / "Recursos-Cuaderno de trabajo"
PG_URL = os.environ.get("PG_URL", "postgresql+psycopg2://postgres@localhost:5432/hidrodatos")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
DATOS_DIR = Path(os.environ.get("DATOS_DIR", RECURSOS / "01 Datasets"))
SQL_DIR = RAIZ / "sql"
REPORTES_DIR = RAIZ / "docs" / "reportes"
LOGS_DIR = RAIZ / "logs"
CRS_TRABAJO = 32617

API_INTENTOS = 3          # reintentos ante errores 5xx o de conexión
API_ESPERA = 5            # segundos; se duplica en cada reintento (5, 10, ...)
UMBRAL_RETENER = 0.05     # si se rechaza más del 5 % del lote, el lote se retiene y no llega a Gold
UMBRAL_ADVERTENCIA = 0.02
MIN_FILAS_RETENCION = 100  # la retención solo aplica a lotes de este tamaño o mayores: 12 lecturas futuras que la API
                           # vuelve a entregar cada día no deben bloquear el pipeline (se cuarentenan y se alertan)

# frescura: la lectura de las 23:45 debe estar disponible antes de las 06:00 → retraso máximo 6,25 h
UMBRALES_OBS = {"frescura_horas": 6.25, "volumen_dia_min": 3500, "volumen_dia_max": 4200,
                "duracion_tarea_s": 600, "tasa_rechazo_adv": UMBRAL_ADVERTENCIA, "tasa_rechazo_crit": UMBRAL_RETENER}

engine = create_engine(PG_URL, future=True)
log = logging.getLogger("hidrodatos")
if not log.handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


class ErrorEsquema(Exception):
    """El archivo o la API cambió su esquema respecto del contrato."""


class LoteRetenido(Exception):
    """El lote no cumple el criterio de aceptación: se retiene y no se publica en Gold."""


# ---------------------------------------------------------------------------
# Infraestructura: entorno, identificador de ejecución, marca de agua, auditoría
# ---------------------------------------------------------------------------
def ejecutar_sql_archivo(ruta) -> None:
    """Ejecuta un archivo .sql sin metacomandos de psql (como 05_objetos_adicionales.sql)."""
    with engine.begin() as cx:
        cx.exec_driver_sql(Path(ruta).read_text(encoding="utf-8"))


def crear_objetos_adicionales() -> None:
    ejecutar_sql_archivo(SQL_DIR / "05_objetos_adicionales.sql")


def reiniciar_entorno() -> None:
    """Equivale a 04_reiniciar_entorno.sql y además limpia los objetos adicionales del equipo."""
    with engine.begin() as cx:
        for (t,) in cx.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'bronze'")).all():
            cx.execute(text(f'DROP TABLE IF EXISTS bronze."{t}" CASCADE'))
        cx.execute(text("TRUNCATE silver.activos, silver.ordenes_trabajo, silver.lecturas, silver.estaciones, "
                        "silver.subcuencas, gold.disponibilidad_activos_diaria, gold.lluvia_subcuenca_diaria, "
                        "quarantine.lecturas_rechazadas, etl_control.auditoria_ejecucion"))
        if cx.execute(text("SELECT to_regclass('etl_control.alerta')")).scalar():
            cx.execute(text("TRUNCATE silver.stg_lecturas_validas, quarantine.geometrias_rechazadas, "
                            "etl_control.calidad_resultado, etl_control.reporte_calidad, etl_control.alerta, "
                            "etl_control.metrica, etl_control.linaje"))
        cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01', actualizado_en = now()"))


def recargar_f1() -> int:
    """Equivale a 02_cargar_ordenes_trabajo.sql sin psql: vacía mant.ordenes_trabajo y la carga desde el CSV del curso."""
    csv = RECURSOS / "02 Base de datos" / "datos" / "ordenes_trabajo.csv"
    cols = "id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, descripcion, updated_at"
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        cur.execute("TRUNCATE mant.ordenes_trabajo")
        with open(csv, encoding="utf-8") as f:
            cur.copy_expert(f"COPY mant.ordenes_trabajo ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')", f)
        cur.execute("UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01' WHERE fuente = 'ordenes_trabajo'")
        cur.execute("SELECT COUNT(*) FROM mant.ordenes_trabajo")
        n = cur.fetchone()[0]
        raw.commit()
    finally:
        raw.close()
    return n


def simular_cambios_f1() -> None:
    """Equivale a 03_simular_cambios_incrementales.sql: 10 órdenes nuevas y 25 órdenes cerradas (updated_at = now())."""
    with engine.begin() as cx:
        cx.execute(text("""
            INSERT INTO mant.ordenes_trabajo (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, descripcion, updated_at)
            SELECT (SELECT MAX(id_orden) FROM mant.ordenes_trabajo) + g, 'ACT-' || LPAD((g * 137 % 1500 + 1)::text, 4, '0'),
                   TIMESTAMP '2026-11-01 07:00' + g * INTERVAL '23 minutes', NULL, 'ABIERTA',
                   CASE WHEN g % 2 = 0 THEN 'Correctivo' ELSE 'Preventivo' END, NULL,
                   'Orden creada en la simulación incremental', now()
            FROM generate_series(1, 10) AS g"""))
        cx.execute(text("""
            UPDATE mant.ordenes_trabajo o SET estado = 'CERRADA', fecha_cierre = o.fecha_apertura + INTERVAL '6 hours',
                   costo = 480.00, updated_at = now()
            WHERE o.id_orden IN (SELECT id_orden FROM mant.ordenes_trabajo
                                 WHERE UPPER(TRIM(estado)) IN ('ABIERTA', 'EN PROCESO', 'EN_PROCESO')
                                   AND fecha_apertura < TIMESTAMP '2026-11-01' ORDER BY id_orden LIMIT 25)"""))


def nuevo_run_id(contexto=None):
    """En Airflow usa el run_id del DAG; fuera de Airflow genera un identificador único."""
    if contexto and contexto.get("run_id"):
        return contexto["run_id"]
    return f"manual__{datetime.now():%Y%m%dT%H%M%S}__{uuid.uuid4().hex[:6]}"


def leer_watermark(fuente):
    with engine.begin() as cx:
        return cx.execute(text("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente = :f"), {"f": fuente}).scalar()


def actualizar_watermark(fuente, valor):
    """Llamar SOLO cuando la carga terminó con éxito."""
    with engine.begin() as cx:
        cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor = :v, actualizado_en = now() WHERE fuente = :f"),
                   {"v": valor, "f": fuente})


def registrar_auditoria(run_id, task_id, inicio, estado, leidas=0, escritas=0, rechazadas=0, error=None,
                        dag_id="hidrodatos_diario"):
    with engine.begin() as cx:
        cx.execute(text("""
            INSERT INTO etl_control.auditoria_ejecucion
                   (run_id, dag_id, task_id, inicio, fin, filas_leidas, filas_escritas, filas_rechazadas, estado, mensaje_error)
            VALUES (:run_id, :dag_id, :task_id, :inicio, :fin, :l, :e, :r, :estado, :error)"""),
            {"run_id": run_id, "dag_id": dag_id, "task_id": task_id, "inicio": inicio, "fin": datetime.now(),
             "l": int(leidas), "e": int(escritas), "r": int(rechazadas), "estado": estado, "error": error})


LINAJE = {
    "extraer_ordenes": ("mant.ordenes_trabajo (F1)", "bronze.ordenes_trabajo"),
    "extraer_activos": ("activos_catalogo.csv (F2)", "bronze.activos_catalogo"),
    "extraer_api": ("API REST /lecturas (F3)", "bronze.lecturas_api"),
    "extraer_geo": ("estaciones.gpkg (F4), subcuencas.shp (F5)", "bronze.estaciones, bronze.subcuencas"),
    "validar_calidad": ("bronze.lecturas_api, bronze.estaciones, bronze.subcuencas",
                        "silver.stg_lecturas_validas, quarantine.lecturas_rechazadas, quarantine.geometrias_rechazadas"),
    "cargar_silver": ("bronze.*, silver.stg_lecturas_validas",
                      "silver.ordenes_trabajo, silver.activos, silver.lecturas, silver.estaciones, silver.subcuencas"),
    "construir_gold": ("silver.ordenes_trabajo, silver.activos, silver.lecturas, silver.estaciones, silver.subcuencas",
                       "gold.disponibilidad_activos_diaria, gold.lluvia_subcuenca_diaria"),
    "reporte_calidad": ("etl_control.calidad_resultado, silver.lecturas", "etl_control.reporte_calidad, etl_control.metrica"),
}


def registrar_linaje(run_id, task_id):
    if task_id in LINAJE:
        with engine.begin() as cx:
            cx.execute(text("INSERT INTO etl_control.linaje (run_id, task_id, entrada, salida) VALUES (:r, :t, :e, :s)"),
                       {"r": run_id, "t": task_id, "e": LINAJE[task_id][0], "s": LINAJE[task_id][1]})


# ---------------------------------------------------------------------------
# Alertas
# ---------------------------------------------------------------------------
def enviar_alerta(severidad, mensaje, run_id=None, task_id=None, metrica=None):
    """Registra la alerta en el log, en etl_control.alerta y, si están configurados, en Teams y por correo.
    Variables opcionales: TEAMS_WEBHOOK_URL, SMTP_HOST, SMTP_PORT, ALERTA_CORREO_DE, ALERTA_CORREO_PARA."""
    canales = ["log", "tabla"]
    linea = f"[{severidad}] {task_id or ''} {mensaje}"
    log.warning("ALERTA %s", linea)
    LOGS_DIR.mkdir(exist_ok=True)
    with open(LOGS_DIR / "alertas.log", "a", encoding="utf-8") as f:
        f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S} run={run_id} {linea}\n")
    hook = os.environ.get("TEAMS_WEBHOOK_URL")
    if hook:
        try:
            requests.post(hook, json={"text": f"**HidroDatos · {severidad}** · {linea} · run {run_id}"}, timeout=10)
            canales.append("teams")
        except requests.RequestException as e:
            log.error("No se pudo enviar a Teams: %s", e)
    if os.environ.get("SMTP_HOST") and os.environ.get("ALERTA_CORREO_PARA"):
        try:
            import smtplib
            from email.message import EmailMessage
            m = EmailMessage()
            m["Subject"] = f"[HidroDatos] {severidad}: {task_id or metrica or 'pipeline'}"
            m["From"], m["To"] = os.environ.get("ALERTA_CORREO_DE", "hidrodatos@localhost"), os.environ["ALERTA_CORREO_PARA"]
            m.set_content(f"{linea}\nEjecución: {run_id}")
            with smtplib.SMTP(os.environ["SMTP_HOST"], int(os.environ.get("SMTP_PORT", 25)), timeout=10) as s:
                s.send_message(m)
            canales.append("correo")
        except Exception as e:                                              # la alerta nunca debe tumbar el pipeline
            log.error("No se pudo enviar el correo: %s", e)
    try:
        with engine.begin() as cx:
            cx.execute(text("INSERT INTO etl_control.alerta (run_id, task_id, severidad, metrica, mensaje, canal) "
                            "VALUES (:r, :t, :s, :m, :msg, :c)"),
                       {"r": run_id, "t": task_id, "s": severidad, "m": metrica, "msg": mensaje[:1000], "c": "+".join(canales)})
    except Exception as e:
        log.error("No se pudo registrar la alerta en la base: %s", e)


def alerta_falla(contexto):
    """Callback de Airflow ante una falla definitiva (agotados los reintentos)."""
    ti = contexto.get("task_instance")
    dag = contexto.get("dag")
    enviar_alerta("Crítica", f"DAG {dag.dag_id if dag else ''} · la tarea falló definitivamente: {contexto.get('exception')}",
                  run_id=contexto.get("run_id"), task_id=ti.task_id if ti else None)


def tarea_auditada(task_id):
    """Decorador: audita inicio/fin/estado/conteos de la tarea, registra el linaje y alerta si falla.
    La función decorada recibe **contexto (incluye run_id) y devuelve {leidas, escritas, rechazadas}."""
    def deco(fn):
        @functools.wraps(fn)
        def envoltura(**contexto):
            run_id = nuevo_run_id(contexto)
            contexto["run_id"] = run_id
            dag = contexto.get("dag")
            dag_id = dag.dag_id if dag else "hidrodatos_diario"
            inicio = datetime.now()
            try:
                m = fn(**contexto) or {}
            except Exception as e:
                registrar_auditoria(run_id, task_id, inicio, "failed", error=f"{type(e).__name__}: {e}"[:500], dag_id=dag_id)
                if "task_instance" not in contexto:                         # fuera de Airflow, alertamos aquí
                    enviar_alerta("Crítica", f"{type(e).__name__}: {e}", run_id=run_id, task_id=task_id)
                raise
            registrar_auditoria(run_id, task_id, inicio, "success", leidas=m.get("leidas", 0),
                                escritas=m.get("escritas", 0), rechazadas=m.get("rechazadas", 0), dag_id=dag_id)
            registrar_linaje(run_id, task_id)
            return {k: (int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v) for k, v in m.items()}
        return envoltura
    return deco


# ---------------------------------------------------------------------------
# Bronze
# ---------------------------------------------------------------------------
def agregar_columnas_tecnicas(df, fuente, run_id):
    """_fuente, _fecha_ingesta, _id_ejecucion y _hash_registro (hash del contenido de origen)."""
    df = df.copy()
    base = pd.DataFrame(df)
    if "geometry" in base.columns:
        base = base.assign(geometry=df.geometry.to_wkb(hex=True))
    df["_fuente"] = fuente
    df["_fecha_ingesta"] = pd.Timestamp.now()
    df["_id_ejecucion"] = run_id
    df["_hash_registro"] = pd.util.hash_pandas_object(base, index=False).astype(str).values
    return df


def cargar_bronze(df, tabla, run_id):
    """Bronze conserva el dato crudo: se agrega (append), nunca se transforma.
    Si la misma ejecución se repite (reintento), primero se retiran sus filas para no duplicarlas."""
    with engine.begin() as cx:
        if cx.execute(text("SELECT to_regclass(:t)"), {"t": f"bronze.{tabla}"}).scalar():
            cx.execute(text(f"DELETE FROM bronze.{tabla} WHERE _id_ejecucion = :r"), {"r": run_id})
        df.to_sql(tabla, cx, schema="bronze", if_exists="append", index=False, chunksize=5000, method="multi")
    return len(df)


def _existe(tabla) -> bool:
    with engine.begin() as cx:
        return bool(cx.execute(text("SELECT to_regclass(:t)"), {"t": tabla}).scalar())


# ---------------------------------------------------------------------------
# Extracción
# ---------------------------------------------------------------------------
COLUMNAS_F2 = ["id_activo", "nombre", "tipo", "ubicacion_id", "fecha_instalacion", "criticidad"]
COLUMNAS_F3 = ["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"]


@tarea_auditada("extraer_ordenes")
def extraer_ordenes(**contexto):
    """F1 · carga incremental por marca de agua (updated_at)."""
    run_id = contexto["run_id"]
    wm = leer_watermark("ordenes_trabajo")
    df = pd.read_sql(text("SELECT * FROM mant.ordenes_trabajo WHERE updated_at > :wm"), engine, params={"wm": wm})
    n = cargar_bronze(agregar_columnas_tecnicas(df, "F1", run_id), "ordenes_trabajo", run_id) if len(df) else 0
    # La marca de agua se actualiza en cargar_silver(), cuando todo terminó bien.
    return {"leidas": len(df), "escritas": n}


@tarea_auditada("extraer_activos")
def extraer_activos(**contexto):
    """F2 · carga completa del catálogo (CSV semanal, sin campo de control). Valida el esquema antes de cargar."""
    run_id = contexto["run_id"]
    archivo = DATOS_DIR / "F2_activos" / os.environ.get("F2_ARCHIVO", "activos_catalogo.csv")
    df = pd.read_csv(archivo, dtype=str)
    faltan = [c for c in COLUMNAS_F2 if c not in df.columns]
    sobran = [c for c in df.columns if c not in COLUMNAS_F2]
    if faltan:
        raise ErrorEsquema(f"{archivo.name}: cambio de esquema. Faltan {faltan}; columnas nuevas o renombradas: {sobran}")
    with engine.begin() as cx:
        cx.execute(text("DROP TABLE IF EXISTS bronze.activos_catalogo"))      # carga completa: reemplazo total
    n = cargar_bronze(agregar_columnas_tecnicas(df, "F2", run_id), "activos_catalogo", run_id)
    return {"leidas": len(df), "escritas": n}


def _get_con_reintentos(url, params, intentos=None, espera=None, timeout=10):
    """Reintenta ante errores 5xx o de conexión, con espera exponencial (espera, 2·espera, 4·espera...)."""
    intentos = intentos or API_INTENTOS
    espera = API_ESPERA if espera is None else espera
    motivo = ""
    for k in range(1, intentos + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            if r.status_code < 500:
                r.raise_for_status()
                return r.json()
            motivo = f"HTTP {r.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            motivo = type(e).__name__
        if k < intentos:
            log.warning("Intento %s fallido (%s); nuevo intento en %s s", k, motivo, espera * 2 ** (k - 1))
            time.sleep(espera * 2 ** (k - 1))
    raise RuntimeError(f"La API no respondió después de {intentos} intentos ({motivo})")


@tarea_auditada("extraer_api")
def extraer_api(**contexto):
    """F3 · carga incremental desde la API con ?desde= y paginación. Bronze guarda el dato tal como llegó."""
    run_id = contexto["run_id"]
    wm = leer_watermark("lecturas_api")
    registros, pagina = [], 1
    while True:
        resp = _get_con_reintentos(f"{API_URL}/lecturas", {"desde": wm.strftime("%Y-%m-%dT%H:%M:%S"),
                                                           "pagina": pagina, "limite": 10000})
        registros.extend(resp["datos"])
        if pagina >= resp["total_paginas"]:
            break
        pagina += 1
    df = pd.DataFrame(registros)
    if len(df):
        faltan = [c for c in COLUMNAS_F3 if c not in df.columns]
        if faltan:
            raise ErrorEsquema(f"La API cambió su esquema. Faltan {faltan}; columnas recibidas: {list(df.columns)}")
        df = df[COLUMNAS_F3].astype("string")                               # texto tal como llegó; los nulos quedan NULL
    n = cargar_bronze(agregar_columnas_tecnicas(df, "F3", run_id), "lecturas_api", run_id) if len(df) else 0
    # La nueva marca de agua NO es el máximo bruto de ts: las fechas futuras (p. ej. 2027) la dejarían
    # adelantada y la API ya no entregaría datos reales. Se calcula en cargar_silver() sobre ts ≤ ahora.
    return {"leidas": len(df), "escritas": n}


@tarea_auditada("extraer_geo")
def extraer_geo(**contexto):
    """F4 y F5 · capas geoespaciales; Bronze conserva el CRS original (F4 = 32617, F5 = 4326)."""
    import geopandas as gpd
    run_id = contexto["run_id"]
    est = gpd.read_file(DATOS_DIR / "F4_estaciones" / "estaciones.gpkg")
    sub = gpd.read_file(DATOS_DIR / "F5_subcuencas" / "subcuencas.shp")
    log.info("CRS F4: %s | CRS F5: %s", est.crs, sub.crs)
    agregar_columnas_tecnicas(est, "F4", run_id).to_postgis("estaciones", engine, schema="bronze", if_exists="replace")
    agregar_columnas_tecnicas(sub, "F5", run_id).to_postgis("subcuencas", engine, schema="bronze", if_exists="replace")
    return {"leidas": len(est) + len(sub), "escritas": len(est) + len(sub)}


# ---------------------------------------------------------------------------
# Calidad (Laboratorio No. 2)
# ---------------------------------------------------------------------------
def enviar_a_cuarentena(rechazados, run_id):
    """Guarda en quarantine.lecturas_rechazadas el registro original, la regla y el motivo.
    Una lectura rechazada por la misma regla se registra una sola vez (índice único)."""
    if rechazados is None or rechazados.empty:
        return 0
    filas = []
    for r in rechazados.to_dict(orient="records"):
        original = {k: (None if pd.isna(r[k]) else str(r[k])) for k in vc.COLUMNAS_LECTURAS}
        filas.append({"reg": json.dumps(original, ensure_ascii=False), "regla": r["_regla"], "motivo": r["_motivo"], "run": run_id})
    with engine.begin() as cx:
        cx.execute(text("INSERT INTO quarantine.lecturas_rechazadas (registro_original, regla, motivo, _id_ejecucion) "
                        "VALUES (CAST(:reg AS jsonb), :regla, :motivo, :run) ON CONFLICT DO NOTHING"), filas)
    return len(filas)


def _guardar_resultados(run_id, nivel, df, col_id="regla_id"):
    with engine.begin() as cx:
        for r in df.to_dict(orient="records"):
            ident = r[col_id]
            if nivel == "regla":
                dim, sev = vc.REGLAS_DF.set_index("regla_id").loc[ident, ["dimension", "severidad"]]
                ev, fa = r["evaluados"], r["fallas"]
            else:
                dim, sev, ev, fa = ident, None, r["total"], r["afectados"]
            cx.execute(text("INSERT INTO etl_control.calidad_resultado (run_id, nivel, regla_id, dimension, severidad, evaluados, fallas) "
                            "VALUES (:r, :n, :i, :d, :s, :e, :f)"),
                       {"r": run_id, "n": nivel, "i": ident, "d": dim, "s": sev, "e": int(ev), "f": int(fa)})


@tarea_auditada("validar_calidad")
def validar_calidad(**contexto):
    """Aplica las reglas de validaciones_calidad.py a las lecturas de Bronze y a las capas F4/F5.
    Rechazados → cuarentena; válidos → silver.stg_lecturas_validas (los carga cargar_silver).
    Si la tasa de rechazo supera UMBRAL_RETENER, el lote se retiene (LoteRetenido) y no llega a Gold."""
    import geopandas as gpd
    run_id = contexto["run_id"]
    ahora = pd.Timestamp(contexto.get("ahora") or pd.Timestamp.now())
    if not _existe("bronze.estaciones"):
        raise RuntimeError("Falta bronze.estaciones: ejecute extraer_geo antes de validar_calidad")
    with engine.begin() as cx:
        cx.execute(text("DELETE FROM silver.stg_lecturas_validas"))           # tabla transitoria
        cx.execute(text("DELETE FROM etl_control.calidad_resultado WHERE run_id = :r"), {"r": run_id})
        cx.execute(text("DELETE FROM quarantine.lecturas_rechazadas WHERE _id_ejecucion = :r"), {"r": run_id})
    estaciones_validas = set(pd.read_sql(text("SELECT estacion_id FROM bronze.estaciones"), engine)["estacion_id"])

    rech = esc = 0
    lect = pd.DataFrame(columns=vc.COLUMNAS_LECTURAS)
    if _existe("bronze.lecturas_api"):
        lect = pd.read_sql(text("SELECT estacion_id, ts, lluvia_mm, nivel_m, temp_c FROM bronze.lecturas_api "
                                "WHERE _id_ejecucion = :r"), engine, params={"r": run_id})
    n = len(lect)
    if n:
        res = vc.validar_lecturas(lect, estaciones_validas, ahora=ahora)
        rech = enviar_a_cuarentena(res["rechazados"], run_id)
        _guardar_resultados(run_id, "regla", res["por_regla"])
        _guardar_resultados(run_id, "dimension", res["por_dimension"], col_id="dimension")
        v = res["validos"].assign(run_id=run_id)
        v.to_sql("stg_lecturas_validas", engine, schema="silver", if_exists="append", index=False, chunksize=5000, method="multi")
        esc = len(v)
    else:
        sin = pd.DataFrame([{"dimension": d, "reglas": ", ".join(r), "total": 0, "validos": 0, "afectados": 0}
                            for d, r in vc.DIMENSIONES.items()])
        _guardar_resultados(run_id, "dimension", sin, col_id="dimension")

    est = gpd.read_postgis("SELECT * FROM bronze.estaciones", engine, geom_col="geometry")
    sub = gpd.read_postgis("SELECT * FROM bronze.subcuencas", engine, geom_col="geometry")
    geo = vc.validar_geometrias(est, sub)
    _guardar_resultados(run_id, "regla", geo["resumen"])
    _guardar_resultados(run_id, "dimension", pd.DataFrame([{"dimension": "Validez geoespacial", **geo["dimension"]}]), col_id="dimension")
    with engine.begin() as cx:
        for h in geo["hallazgos"].to_dict(orient="records"):
            cx.execute(text("INSERT INTO quarantine.geometrias_rechazadas (objeto, id_objeto, regla, motivo, accion, _id_ejecucion) "
                            "VALUES (:objeto, :id_objeto, :regla, :motivo, :accion, :r) "
                            "ON CONFLICT (objeto, id_objeto, regla) DO UPDATE SET _id_ejecucion = EXCLUDED._id_ejecucion, fecha = now()"),
                       {**h, "r": run_id})

    if n >= MIN_FILAS_RETENCION and rech / n > UMBRAL_RETENER:
        raise LoteRetenido(f"Lote retenido: {rech} de {n} lecturas rechazadas ({rech / n:.1%} > {UMBRAL_RETENER:.0%}). "
                           "No se carga a Silver ni a Gold; revisar quarantine.lecturas_rechazadas y avisar al productor.")
    return {"leidas": n, "escritas": esc, "rechazadas": rech}


# ---------------------------------------------------------------------------
# Silver
# ---------------------------------------------------------------------------
SQL_SILVER_ORDENES = """
INSERT INTO silver.ordenes_trabajo AS s
       (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, updated_at, _id_ejecucion)
SELECT DISTINCT ON (id_orden)
       id_orden, UPPER(TRIM(id_activo)), fecha_apertura,
       CASE WHEN UPPER(TRIM(estado)) IN ('CERRADA', 'CERRADO') AND fecha_cierre >= fecha_apertura
            THEN fecha_cierre END,                                    -- cierre solo si está cerrada y es coherente
       CASE WHEN UPPER(TRIM(estado)) IN ('CERRADA', 'CERRADO')           THEN 'CERRADA'
            WHEN REPLACE(UPPER(TRIM(estado)), '_', ' ') = 'EN PROCESO'   THEN 'EN_PROCESO'
            WHEN UPPER(TRIM(estado)) = 'ABIERTA'                         THEN 'ABIERTA'
            ELSE 'DESCONOCIDO' END,                                   -- homologa las 10 formas de escribir el estado
       TRIM(tipo_mantenimiento), costo, updated_at, _id_ejecucion
FROM   bronze.ordenes_trabajo
WHERE  _id_ejecucion = :run_id
ORDER  BY id_orden, updated_at DESC
ON CONFLICT (id_orden) DO UPDATE
   SET id_activo = EXCLUDED.id_activo, fecha_apertura = EXCLUDED.fecha_apertura, fecha_cierre = EXCLUDED.fecha_cierre,
       estado = EXCLUDED.estado, tipo_mantenimiento = EXCLUDED.tipo_mantenimiento, costo = EXCLUDED.costo,
       updated_at = EXCLUDED.updated_at, _id_ejecucion = EXCLUDED._id_ejecucion
RETURNING (xmax = 0) AS insertado;
"""

SQL_SILVER_LECTURAS = """
INSERT INTO silver.lecturas (estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion)
SELECT DISTINCT ON (estacion_id, ts) estacion_id, ts, lluvia_mm, nivel_m, temp_c, run_id
FROM   silver.stg_lecturas_validas
WHERE  run_id = :run_id
ORDER  BY estacion_id, ts
ON CONFLICT (estacion_id, ts) DO UPDATE
   SET lluvia_mm = EXCLUDED.lluvia_mm, nivel_m = EXCLUDED.nivel_m, temp_c = EXCLUDED.temp_c,
       _id_ejecucion = EXCLUDED._id_ejecucion
RETURNING (xmax = 0) AS insertado;
"""

SQL_SILVER_ESTACIONES = """
INSERT INTO silver.estaciones (estacion_id, nombre, tipo, elevacion_m, activa, geom)
SELECT estacion_id, TRIM(nombre), tipo, elevacion_m::numeric, (activa::int = 1),
       CASE WHEN geometry IS NULL OR ST_IsEmpty(geometry) OR (ST_X(geometry) = 0 AND ST_Y(geometry) = 0)
            THEN NULL                                                   -- regla G04: coordenada inválida
            ELSE ST_Transform(geometry, 32617) END
FROM   bronze.estaciones
ON CONFLICT (estacion_id) DO UPDATE
   SET nombre = EXCLUDED.nombre, tipo = EXCLUDED.tipo, elevacion_m = EXCLUDED.elevacion_m,
       activa = EXCLUDED.activa, geom = EXCLUDED.geom
RETURNING (xmax = 0) AS insertado;
"""

SQL_SILVER_SUBCUENCAS = """
INSERT INTO silver.subcuencas (id_subcuenca, nombre, cod_cuenca, area_km2, geom)
SELECT id_subcuen, TRIM(nombre), cod_cuenca, ROUND((ST_Area(g) / 1e6)::numeric, 2), g
FROM  (SELECT *, ST_Multi(ST_CollectionExtract(ST_MakeValid(ST_Transform(geometry, 32617)), 3)) AS g
       FROM bronze.subcuencas) x
ON CONFLICT (id_subcuenca) DO UPDATE
   SET nombre = EXCLUDED.nombre, cod_cuenca = EXCLUDED.cod_cuenca, area_km2 = EXCLUDED.area_km2, geom = EXCLUDED.geom
RETURNING (xmax = 0) AS insertado;
"""

TIPOS_ACTIVO = {"generador": "Generador", "generador electrico": "Generador", "compuerta": "Compuerta",
                "pluviometro": "Pluviómetro", "tablero electrico": "Tablero eléctrico", "valvula": "Válvula",
                "sensor de nivel": "Sensor de nivel", "sensor nivel": "Sensor de nivel", "tuberia": "Tubería",
                "bomba": "Bomba", "bomba centrifuga": "Bomba"}


def _sin_acentos(t: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", t) if unicodedata.category(c) != "Mn")


def normalizar_tipo_activo(t):
    """Texto libre → catálogo de 8 tipos ('VALVULA', 'valvula', 'Válvula' → 'Válvula')."""
    if t is None or (isinstance(t, float) and pd.isna(t)):
        return None
    clave = re.sub(r"\s+", " ", _sin_acentos(str(t)).strip().lower())
    return TIPOS_ACTIVO.get(clave, str(t).strip().title())


def transformar_activos(df: pd.DataFrame, run_id: str) -> pd.DataFrame:
    """Bronze F2 → Silver: ID normalizado, tipo del catálogo, fecha ISO, deduplicado por id_activo."""
    d = df.copy()
    d["id_activo"] = d["id_activo"].str.strip().str.upper()
    d["nombre"] = d["nombre"].str.strip()
    d["tipo_activo"] = d["tipo"].map(normalizar_tipo_activo)
    d["fecha_instalacion"] = pd.to_datetime(d["fecha_instalacion"], errors="coerce", format="%Y-%m-%d").dt.date
    d["criticidad"] = d["criticidad"].str.strip().str.title()
    d["_prefiere"] = d["nombre"].eq(d["nombre"].str.upper())                  # entre duplicados, se prefiere 'Bomba' a 'BOMBA'
    d = d.sort_values(["id_activo", "_prefiere"]).drop_duplicates("id_activo", keep="first")
    d["_id_ejecucion"] = run_id
    return d[["id_activo", "nombre", "tipo_activo", "ubicacion_id", "fecha_instalacion", "criticidad", "_id_ejecucion"]]


def upsert_df(cx, df, tabla, claves, schema="silver"):
    """UPSERT de un DataFrame vía tabla de paso. Devuelve (insertados, actualizados)."""
    stg = f"_stg_{tabla}"
    df.to_sql(stg, cx, schema=schema, if_exists="replace", index=False, chunksize=5000, method="multi")
    cols = list(df.columns)
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in claves)
    sql = (f"INSERT INTO {schema}.{tabla} ({', '.join(cols)}) SELECT {', '.join(cols)} FROM {schema}.{stg} "
           f"ON CONFLICT ({', '.join(claves)}) DO UPDATE SET {sets} RETURNING (xmax = 0)")
    ins = [r[0] for r in cx.execute(text(sql)).all()]
    cx.execute(text(f"DROP TABLE {schema}.{stg}"))
    return sum(ins), len(ins) - sum(ins)


def _contar(filas):
    ins = sum(1 for (i,) in filas if i)
    return ins, len(filas) - ins


@tarea_auditada("cargar_silver")
def cargar_silver(**contexto):
    """Carga Silver: órdenes, activos, estaciones, subcuencas y lecturas (UPSERT, idempotente).
    Todo ocurre en una sola transacción; la marca de agua se actualiza SOLO después de confirmarla."""
    run_id = contexto["run_id"]
    detalle = {}
    nuevo_wm_ordenes = nuevo_wm_lecturas = None
    with engine.begin() as cx:
        if _existe("bronze.ordenes_trabajo"):
            detalle["ordenes"] = _contar(cx.execute(text(SQL_SILVER_ORDENES), {"run_id": run_id}).all())
            nuevo_wm_ordenes = cx.execute(text("SELECT MAX(updated_at) FROM bronze.ordenes_trabajo WHERE _id_ejecucion = :r"),
                                          {"r": run_id}).scalar()
        if _existe("bronze.activos_catalogo"):
            act = pd.read_sql(text("SELECT * FROM bronze.activos_catalogo"), cx)
            detalle["activos"] = upsert_df(cx, transformar_activos(act, run_id), "activos", ["id_activo"])
        detalle["estaciones"] = _contar(cx.execute(text(SQL_SILVER_ESTACIONES)).all())
        detalle["subcuencas"] = _contar(cx.execute(text(SQL_SILVER_SUBCUENCAS)).all())
        detalle["lecturas"] = _contar(cx.execute(text(SQL_SILVER_LECTURAS), {"run_id": run_id}).all())
        if _existe("bronze.lecturas_api"):
            ts = pd.read_sql(text("SELECT ts FROM bronze.lecturas_api WHERE _id_ejecucion = :r"), cx, params={"r": run_id})["ts"]
            ts = pd.to_datetime(ts, errors="coerce", format=vc.FORMATO_TS)
            ts = ts[ts <= pd.Timestamp.now()]                                 # ignora fechas futuras y formatos inválidos
            nuevo_wm_lecturas = ts.max() if len(ts) else None
    # --- la transacción se confirmó: ahora sí se avanza la marca de agua ---
    if nuevo_wm_ordenes is not None:
        actualizar_watermark("ordenes_trabajo", nuevo_wm_ordenes)
    if nuevo_wm_lecturas is not None and not pd.isna(nuevo_wm_lecturas):
        actualizar_watermark("lecturas_api", nuevo_wm_lecturas.to_pydatetime())
    log.info("Silver (insertados, actualizados): %s", detalle)
    o = detalle.get("ordenes", (0, 0))
    return {"leidas": o[0] + o[1], "escritas": sum(sum(v) for v in detalle.values()),
            "ordenes_insertadas": o[0], "ordenes_actualizadas": o[1]}


# ---------------------------------------------------------------------------
# Gold
# ---------------------------------------------------------------------------
SQL_GOLD_DISPONIBILIDAD = """
DELETE FROM gold.disponibilidad_activos_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.disponibilidad_activos_diaria
       (fecha, id_activo, tipo_activo, id_subcuenca, ordenes_abiertas, ordenes_cerradas, horas_fuera_servicio, _id_ejecucion)
SELECT o.fecha_apertura::date, o.id_activo, COALESCE(a.tipo_activo, 'NO CATALOGADO'), sc.id_subcuenca,
       COUNT(*) FILTER (WHERE o.estado <> 'CERRADA'),
       COUNT(*) FILTER (WHERE o.estado = 'CERRADA'),
       ROUND(SUM(EXTRACT(EPOCH FROM (o.fecha_cierre - o.fecha_apertura)) / 3600.0)
             FILTER (WHERE o.tipo_mantenimiento = 'Correctivo' AND o.fecha_cierre > o.fecha_apertura)::numeric, 2),
       :run_id
FROM   silver.ordenes_trabajo o
LEFT   JOIN silver.activos a ON a.id_activo = o.id_activo
LEFT   JOIN silver.estaciones e ON e.estacion_id = a.ubicacion_id
LEFT   JOIN LATERAL (SELECT s.id_subcuenca FROM silver.subcuencas s
                     WHERE ST_Within(e.geom, s.geom) ORDER BY s.id_subcuenca LIMIT 1) sc ON TRUE   -- subcuenca vía la estación del activo
WHERE  o.fecha_apertura::date BETWEEN :desde AND :hasta
GROUP  BY o.fecha_apertura::date, o.id_activo, COALESCE(a.tipo_activo, 'NO CATALOGADO'), sc.id_subcuenca;
"""

SQL_GOLD_LLUVIA = """
DELETE FROM gold.lluvia_subcuenca_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.lluvia_subcuenca_diaria
       (fecha, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones, geom, _id_ejecucion)
SELECT l.ts::date, s.id_subcuenca, s.nombre,
       ROUND(SUM(l.lluvia_mm) / NULLIF(COUNT(DISTINCT e.estacion_id), 0), 1),   -- lluvia del día, promedio por estación
       MAX(l.nivel_m), COUNT(DISTINCT e.estacion_id), s.geom, :run_id
FROM   silver.lecturas l
JOIN   silver.estaciones e ON e.estacion_id = l.estacion_id
JOIN   silver.subcuencas s ON ST_Within(e.geom, s.geom)                         -- unión espacial estación–subcuenca
WHERE  l.ts::date BETWEEN :desde AND :hasta
GROUP  BY l.ts::date, s.id_subcuenca, s.nombre, s.geom;
"""


def _ventana(contexto, desde, hasta):
    conf = getattr(contexto.get("dag_run"), "conf", None) or {}
    desde = desde or conf.get("desde") or os.environ.get("GOLD_DESDE", "2026-10-01")
    hasta = hasta or conf.get("hasta") or os.environ.get("GOLD_HASTA", "2026-10-31")
    return desde, hasta


@tarea_auditada("construir_gold")
def construir_gold(desde=None, hasta=None, **contexto):
    """Reemplazo por rango de fechas (DELETE + INSERT en una transacción): idempotente.
    El rango se toma de los argumentos, de dag_run.conf o de GOLD_DESDE / GOLD_HASTA (por defecto, octubre de 2026)."""
    run_id = contexto["run_id"]
    desde, hasta = _ventana(contexto, desde, hasta)
    with engine.begin() as cx:
        for sql in (SQL_GOLD_DISPONIBILIDAD, SQL_GOLD_LLUVIA):
            for sentencia in [s for s in sql.split(";") if s.strip()]:
                cx.execute(text(sentencia), {"desde": desde, "hasta": hasta, "run_id": run_id})
        n1 = cx.execute(text("SELECT COUNT(*) FROM gold.disponibilidad_activos_diaria WHERE fecha BETWEEN :d AND :h"), {"d": desde, "h": hasta}).scalar()
        n2 = cx.execute(text("SELECT COUNT(*) FROM gold.lluvia_subcuenca_diaria WHERE fecha BETWEEN :d AND :h"), {"d": desde, "h": hasta}).scalar()
    return {"leidas": 0, "escritas": n1 + n2, "disponibilidad": n1, "lluvia": n2}


# ---------------------------------------------------------------------------
# Reporte de calidad y métricas de observabilidad
# ---------------------------------------------------------------------------
def calcular_reporte(run_id, ahora=None):
    """Arma el reporte de calidad del lote a partir de etl_control.calidad_resultado."""
    ahora = pd.Timestamp(ahora) if ahora is not None else pd.Timestamp.now()
    dims = pd.read_sql(text("SELECT dimension, evaluados AS total, fallas AS afectados FROM etl_control.calidad_resultado "
                            "WHERE run_id = :r AND nivel = 'dimension'"), engine, params={"r": run_id})
    if dims.empty:
        return pd.DataFrame(), None
    dims["validos"] = dims["total"] - dims["afectados"]
    geo = dims[dims.dimension == "Validez geoespacial"].iloc[0]
    lect = dims[dims.dimension != "Validez geoespacial"].copy()
    lect["reglas"] = lect["dimension"].map(lambda d: ", ".join(vc.DIMENSIONES[d]))
    max_ts = pd.read_sql(text("SELECT MAX(ts) FROM silver.lecturas"), engine).iloc[0, 0]
    retraso = (ahora - pd.Timestamp(max_ts)).total_seconds() / 3600 if pd.notna(max_ts) else None
    rep = vc.reporte_dimensiones(lect, {"total": int(geo.total), "validos": int(geo.validos), "afectados": int(geo.afectados)}, retraso)
    return rep, retraso


def decidir_lote(rep, tasa_rechazo, n_filas=None):
    if tasa_rechazo > UMBRAL_RETENER and (n_filas is None or n_filas >= MIN_FILAS_RETENCION):
        return "Retener el lote"
    return "Publicar en Gold" if (rep["estado"] == "Verde").all() else "Publicar con advertencia"


def evaluar_metricas(run_id, ahora=None):
    """Mide frescura, volumen, duración, tasa de rechazo y errores de tarea; alerta si se superan los umbrales."""
    ahora = pd.Timestamp(ahora) if ahora is not None else pd.Timestamp.now()
    u, filas = UMBRALES_OBS, []

    def m(nombre, valor, umbral, estado, msg=""):
        filas.append({"metrica": nombre, "valor": float(valor), "umbral": umbral, "estado": estado})
        if estado != "ok":
            enviar_alerta("Crítica" if estado == "critica" else "Advertencia", msg, run_id=run_id, task_id="reporte_calidad", metrica=nombre)

    mx = pd.read_sql(text("SELECT MAX(ts) FROM silver.lecturas"), engine).iloc[0, 0]
    if pd.notna(mx):
        h = round((ahora - pd.Timestamp(mx)).total_seconds() / 3600, 1)
        m("frescura_horas", h, f"≤ {u['frescura_horas']} h", "ok" if h <= u["frescura_horas"] else "critica",
          f"Datos desactualizados: la última lectura es de hace {h} h (SLA {u['frescura_horas']} h)")
    dias = pd.read_sql(text("SELECT ts::date AS dia, COUNT(*) AS n, MAX(ts) AS fin FROM silver.lecturas GROUP BY 1 ORDER BY 1"), engine)
    completos = dias[pd.to_datetime(dias["fin"]).dt.hour * 60 + pd.to_datetime(dias["fin"]).dt.minute >= 23 * 60 + 45]
    if len(completos):
        ult = completos.iloc[-1]
        ok = u["volumen_dia_min"] <= ult["n"] <= u["volumen_dia_max"]
        m("volumen_lecturas_dia", int(ult["n"]), f"{u['volumen_dia_min']}–{u['volumen_dia_max']}", "ok" if ok else "critica",
          f"Volumen fuera de lo esperado el {ult['dia']}: {int(ult['n'])} lecturas")
    dur = pd.read_sql(text("SELECT task_id, EXTRACT(EPOCH FROM (fin - inicio)) AS s FROM etl_control.auditoria_ejecucion "
                           "WHERE run_id = :r ORDER BY s DESC LIMIT 1"), engine, params={"r": run_id})
    if len(dur):
        s = round(float(dur.s[0]), 1)
        m("duracion_max_tarea_s", s, f"≤ {u['duracion_tarea_s']} s", "ok" if s <= u["duracion_tarea_s"] else "advertencia",
          f"La tarea {dur.task_id[0]} tardó {s} s (umbral {u['duracion_tarea_s']} s)")
    rr = pd.read_sql(text("SELECT filas_leidas, filas_rechazadas FROM etl_control.auditoria_ejecucion "
                          "WHERE run_id = :r AND task_id = 'validar_calidad' AND estado = 'success'"), engine, params={"r": run_id})
    if len(rr) and rr.filas_leidas[0] and rr.filas_leidas[0] >= MIN_FILAS_RETENCION:  # lotes pequeños: la tasa no es representativa
        t = round(rr.filas_rechazadas[0] / rr.filas_leidas[0], 4)
        est = "critica" if t > u["tasa_rechazo_crit"] else ("advertencia" if t > u["tasa_rechazo_adv"] else "ok")
        m("tasa_rechazo", t, f"≤ {u['tasa_rechazo_adv']:.0%} (crítica > {u['tasa_rechazo_crit']:.0%})", est,
          f"Tasa de rechazo de {t:.2%} en el lote")
    err = pd.read_sql(text("SELECT COUNT(*) AS n FROM etl_control.auditoria_ejecucion WHERE run_id = :r AND estado = 'failed'"),
                      engine, params={"r": run_id}).n[0]
    m("errores_tarea", int(err), "0", "ok" if err == 0 else "critica", f"{err} tarea(s) fallaron en la ejecución")
    out = pd.DataFrame(filas)
    with engine.begin() as cx:
        cx.execute(text("DELETE FROM etl_control.metrica WHERE run_id = :r"), {"r": run_id})
        for r in filas:
            cx.execute(text("INSERT INTO etl_control.metrica (run_id, metrica, valor, umbral, estado) VALUES (:r, :m, :v, :u, :e)"),
                       {"r": run_id, "m": r["metrica"], "v": r["valor"], "u": r["umbral"], "e": r["estado"]})
    return out


@tarea_auditada("reporte_calidad")
def reporte_calidad(**contexto):
    """Calcula los indicadores por dimensión, decide el destino del lote, guarda el reporte (tabla y CSV) y evalúa métricas."""
    run_id = contexto["run_id"]
    ahora = contexto.get("ahora")
    rep, retraso = calcular_reporte(run_id, ahora)
    if rep.empty:
        return {"leidas": 0, "escritas": 0}
    aud = pd.read_sql(text("SELECT filas_leidas, filas_rechazadas FROM etl_control.auditoria_ejecucion "
                           "WHERE run_id = :r AND task_id = 'validar_calidad' AND estado = 'success' ORDER BY id DESC LIMIT 1"),
                      engine, params={"r": run_id})
    tasa = (aud.filas_rechazadas[0] / aud.filas_leidas[0]) if len(aud) and aud.filas_leidas[0] else 0.0
    rep["decision"] = decidir_lote(rep, tasa, int(aud.filas_leidas[0]) if len(aud) else None)
    with engine.begin() as cx:
        cx.execute(text("DELETE FROM etl_control.reporte_calidad WHERE run_id = :r"), {"r": run_id})
        for r in rep.to_dict(orient="records"):
            cx.execute(text("INSERT INTO etl_control.reporte_calidad (run_id, dimension, reglas, total, validos, pct, umbral, estado, decision) "
                            "VALUES (:r, :d, :re, :t, :v, :p, :u, :e, :dec)"),
                       {"r": run_id, "d": r["dimension"], "re": r["reglas"], "t": r["total"], "v": r["validos"],
                        "p": r["pct"], "u": r["umbral"], "e": r["estado"], "dec": r["decision"]})
    REPORTES_DIR.mkdir(parents=True, exist_ok=True)
    rep.to_csv(REPORTES_DIR / f"reporte_calidad_{re.sub(r'[^A-Za-z0-9_-]', '_', run_id)}.csv", index=False, encoding="utf-8-sig")
    evaluar_metricas(run_id, ahora)
    return {"leidas": int(rep.total.max()), "escritas": len(rep), "decision": rep["decision"][0]}


# ---------------------------------------------------------------------------
# Ejecución manual (fuera de Airflow)
# ---------------------------------------------------------------------------
def ejecutar_pipeline(run_id=None, continuar_ante_error=True, **kw):
    """Ejecuta el pipeline completo en el orden del DAG. Con continuar_ante_error=True, si una fuente falla
    (p. ej., la API) se registra el error y se sigue con el resto; si falla una etapa posterior se detiene."""
    run_id = run_id or nuevo_run_id()
    estado = {}
    for f in (extraer_ordenes, extraer_activos, extraer_api, extraer_geo):
        try:
            estado[f.__name__] = f(run_id=run_id, **kw)
        except Exception as e:
            estado[f.__name__] = f"FALLÓ: {type(e).__name__}: {e}"
            if not continuar_ante_error:
                return run_id, estado
    for f in (validar_calidad, cargar_silver, construir_gold, reporte_calidad):
        try:
            estado[f.__name__] = f(run_id=run_id, **kw)
        except Exception as e:
            estado[f.__name__] = f"FALLÓ: {type(e).__name__}: {e}"
            break
    return run_id, estado


if __name__ == "__main__":
    rid, est = ejecutar_pipeline()
    print("run_id:", rid)
    for k, v in est.items():
        print(f"  {k:16s} {v}")
