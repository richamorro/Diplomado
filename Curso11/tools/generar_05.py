from nb import construir, SETUP
M, C = "md", "code"
celdas = [
(M, """# Sesión 3 · Orquestación, Trazabilidad y Monitoreo de Flujos de Datos
Actividad 3.1 (DAG en papel) y **Laboratorio No. 3** (orquestación con Apache Airflow, auditoría, linaje, métricas, alertas, simulación de fallas, runbook y bitácora).

Código: [`dags/hidrodatos_diario.py`](../dags/hidrodatos_diario.py) · [`src/etl_hidrodatos.py`](../src/etl_hidrodatos.py)."""),
(C, SETUP),
(M, """## Actividad 3.1 · Diseño del DAG en papel
Se descompone el pipeline de los laboratorios 1 y 2 en tareas con dependencias, reintentos y tiempo máximo."""),
(C, '''ret, esp, tmax = "3 / 5 min (exp.)", "", "10 min"
dag_tabla = pd.DataFrame([
 [1, "extraer_ordenes", "—", "PythonOperator", ret, tmax],
 [2, "extraer_activos", "—", "PythonOperator", ret, tmax],
 [3, "extraer_api", "—", "PythonOperator", ret, tmax],
 [4, "extraer_geo", "—", "PythonOperator", ret, tmax],
 [5, "validar_calidad", "extraer_ordenes, extraer_activos, extraer_api, extraer_geo", "PythonOperator", ret, tmax],
 [6, "cargar_silver", "validar_calidad", "PythonOperator", ret, tmax],
 [7, "construir_gold", "cargar_silver", "PythonOperator", ret, tmax],
 [8, "reporte_calidad", "construir_gold", "PythonOperator", ret, tmax],
], columns=["#", "Tarea (task_id)", "Depende de", "Operador", "Reintentos / espera", "Tiempo máx."])
display(dag_tabla)
print("Programación (schedule): 0 5 * * *   |   catchup: False   |   Propietario: equipo_datos")'''),
(C, '''from diagramas import dag as dibujar_dag
ruta = dibujar_dag("dag_hidrodatos_diario",
   {"extraer_ordenes": (0, 0, "fuentes"), "extraer_activos": (0, 1, "fuentes"), "extraer_api": (0, 2, "fuentes"), "extraer_geo": (0, 3, "fuentes"),
    "validar_calidad": (1.6, 1.5, "tarea"), "cargar_silver": (3.0, 1.5, "silver"), "construir_gold": (4.4, 1.5, "gold"), "reporte_calidad": (5.7, 1.5, "tarea")},
   [("extraer_ordenes", "validar_calidad"), ("extraer_activos", "validar_calidad"), ("extraer_api", "validar_calidad"), ("extraer_geo", "validar_calidad"),
    ("validar_calidad", "cargar_silver"), ("cargar_silver", "construir_gold"), ("construir_gold", "reporte_calidad")],
   "DAG hidrodatos_diario · 05:00 diario · 3 reintentos con espera exponencial")
display(Image(str(ruta)))'''),
(M, """## Laboratorio No. 3 · Orquestación, trazabilidad y monitoreo (20 %)

### Ajustes del equipo respecto al DAG de referencia
- **Se agrega `extraer_activos` (F2).** El DAG de referencia tenía 3 extracciones; sin el catálogo no se puede completar `gold.disponibilidad_activos_diaria`.
- **`max_active_runs=1`**: nunca corren dos ejecuciones a la vez sobre las mismas tablas.
- **`execution_timeout` de 10 min** por tarea y **espera exponencial** con máximo de 30 min.
- **`sys.path`** apunta a `../src`: no hace falta copiar `etl_hidrodatos.py` a la carpeta de Airflow.
- **Rango de Gold por parámetro** (`dag_run.conf` con `desde` y `hasta`) para reprocesar fechas.
- **Esquema validado** antes de cargar (CSV de F2 y respuesta de la API de F3).
- **Espera de reintentos configurable** con `HIDRO_RETRY_DELAY_SEG` (5 min por defecto; 2 s para pruebas)."""),
(M, """### Pasos 1–3 · funciones como tareas, programación y auditoría
Cada función está decorada con `@tarea_auditada`, que registra en `etl_control.auditoria_ejecucion`: `run_id`, `dag_id`, `task_id`, inicio, fin, filas leídas / escritas / rechazadas, estado y mensaje de error. Además guarda el **linaje** y dispara una alerta si la tarea falla. En Airflow, `run_id` es el del DAG, así que todas las tareas de una ejecución comparten identificador.

Estructura de la tabla de auditoría:"""),
(C, '''display(u.sql("""SELECT column_name AS campo, data_type AS tipo FROM information_schema.columns
                 WHERE table_schema='etl_control' AND table_name='auditoria_ejecucion' ORDER BY ordinal_position"""))'''),
(M, """### Escenario del laboratorio
Se parte de un entorno limpio y se ejecuta el pipeline en 6 situaciones: una carga inicial, una repetición, una con cambios en F1 y tres con fallas (API caída, cambio de esquema del CSV y lote con 30 % de lecturas negativas). Después de cada falla se ejecuta la **recuperación** y se mide cuánto tarda."""),
(C, '''import os, time
etl.crear_objetos_adicionales(); etl.recargar_f1(); etl.reiniciar_entorno()
api = u.iniciar_api()
corridas = []                       # (run_id, descripción)
tiempos = {}

def corrida(run_id, desc, **kw):
    t = time.time()
    _, estado = etl.ejecutar_pipeline(run_id=run_id, **kw)
    corridas.append((run_id, desc))
    dur = round(time.time() - t, 1)
    fallas = {k: str(v)[:110] for k, v in estado.items() if str(v).startswith("FALL")}
    return estado, dur, fallas

# 1 · carga inicial
e1, d1, f1 = corrida("sched_2026-11-01_E1", "Carga inicial", ahora="2026-11-01 05:00:00")
# 2 · mismo día, sin novedades
e2, d2, f2 = corrida("sched_2026-11-01_E2", "Repetida (idempotente)", ahora="2026-11-01 05:00:00")
# 3 · con cambios en F1 (10 nuevas + 25 cerradas)
etl.simular_cambios_f1()
e3, d3, f3 = corrida("sched_2026-11-02_E3", "Con cambios en F1", ahora="2026-11-01 05:00:00")
print("E1", d1, "s", f1 or "OK", "\\nE2", d2, "s", f2 or "OK", "\\nE3", d3, "s", f3 or "OK")
print("E3 órdenes leídas por la marca de agua:", e3["extraer_ordenes"]["leidas"], "| insertadas:", e3["cargar_silver"]["ordenes_insertadas"], "| actualizadas:", e3["cargar_silver"]["ordenes_actualizadas"])'''),
(M, """## Pasos 6 · Simulación de cuatro fallas
### Falla 1 · API no disponible"""),
(C, '''# Cómo se provoca: la API simulada responde HTTP 500 (modo error500). Espera de reintento reducida a 1 s para el ejercicio.
api500 = u.iniciar_api(modo="error500", puerto=8001)
url0, esp0 = etl.API_URL, etl.API_ESPERA
etl.API_URL, etl.API_ESPERA = "http://localhost:8001", 1
e4, d4, f4 = corrida("sched_2026-11-03_E4_falla1", "Falla 1 · API caída", ahora="2026-11-01 05:00:00")
etl.API_URL, etl.API_ESPERA = url0, esp0
u.detener_api(api500)
print("Falla detectada:", f4)
print("Tareas que sí terminaron:", [k for k, v in e4.items() if not str(v).startswith("FALL")])
display(u.sql("SELECT severidad, task_id, mensaje, canal FROM etl_control.alerta WHERE run_id = 'sched_2026-11-03_E4_falla1'"))
wm = etl.leer_watermark("lecturas_api"); print("Marca de agua de F3 (no avanzó):", wm)
# Recuperación: la API vuelve y se relanza el pipeline
e5, d5, f5 = corrida("sched_2026-11-03_E5_recuperacion1", "Recuperación falla 1", ahora="2026-11-01 05:00:00")
tiempos["API"] = d5; print("Recuperación:", f5 or "OK", "en", d5, "s")'''),
(M, "### Falla 2 · Cambio de esquema en el CSV (columna renombrada)"),
(C, '''# Cómo se provoca: se entrega activos_catalogo_v2_esquema_cambiado.csv (id_activo → codigo_activo, tipo → tipo_activo)
nuevo = pd.read_csv(etl.DATOS_DIR / "F2_activos" / "activos_catalogo_v2_esquema_cambiado.csv", nrows=1)
print("Columnas del CSV nuevo:", list(nuevo.columns))
os.environ["F2_ARCHIVO"] = "activos_catalogo_v2_esquema_cambiado.csv"
e6, d6, f6 = corrida("sched_2026-11-04_E6_falla2", "Falla 2 · esquema CSV", ahora="2026-11-01 05:00:00")
del os.environ["F2_ARCHIVO"]
print("Falla detectada:", f6)
print("Resto del pipeline:", {k: ("FALLÓ" if str(v).startswith("FALL") else "OK") for k, v in e6.items()})
print("silver.activos intacto:", int(u.sql("SELECT COUNT(*) n FROM silver.activos").n[0]), "filas")
display(u.sql("SELECT severidad, task_id, left(mensaje, 150) AS mensaje FROM etl_control.alerta WHERE run_id = 'sched_2026-11-04_E6_falla2'"))
e7, d7, f7 = corrida("sched_2026-11-04_E7_recuperacion2", "Recuperación falla 2", ahora="2026-11-01 05:00:00")
tiempos["CSV"] = d7; print("Recuperación (con el CSV original):", f7 or "OK", "en", d7, "s")'''),
(M, "### Falla 3 · Lote con 30 % de lecturas negativas"),
(C, '''# Cómo se provoca: la API en modo 'negativos' entrega 30 % de lluvias negativas. Se relee el histórico completo (marca de agua a 1900).
apin = u.iniciar_api(modo="negativos", puerto=8003)
etl.API_URL = "http://localhost:8003"
wm_orig = etl.leer_watermark("lecturas_api"); etl.actualizar_watermark("lecturas_api", "1900-01-01")
silver_antes = int(u.sql("SELECT COUNT(*) n FROM silver.lecturas").n[0])
e8, d8, f8 = corrida("sched_2026-11-05_E8_falla3", "Falla 3 · 30 % negativos", ahora="2026-11-01 05:00:00")
etl.API_URL = url0; u.detener_api(apin)
print("Falla detectada:", f8)
print("Tareas posteriores ejecutadas:", [k for k in ("cargar_silver", "construir_gold", "reporte_calidad") if k in e8])
import re
mm = re.search(r"\((\d+(?:\.\d+)?)% > ", f8["validar_calidad"]); tasa_txt = mm.group(1) + " %"
print(f"Tasa de rechazo del lote: {tasa_txt} (umbral de retención: 5 %)")
print("silver.lecturas antes/después:", silver_antes, "→", int(u.sql("SELECT COUNT(*) n FROM silver.lecturas").n[0]), "(el lote no entró a Silver)")
display(u.sql("SELECT severidad, task_id, left(mensaje, 170) AS mensaje FROM etl_control.alerta WHERE run_id = 'sched_2026-11-05_E8_falla3'"))
# Recuperación: la API entrega datos correctos y se relee el histórico; el UPSERT lo deja idempotente
e9, d9, f9 = corrida("sched_2026-11-05_E9_recuperacion3", "Recuperación falla 3", ahora="2026-11-01 05:00:00")
tiempos["Negativos"] = d9; print("Recuperación:", f9 or "OK", "en", d9, "s | silver.lecturas:", int(u.sql("SELECT COUNT(*) n FROM silver.lecturas").n[0]))'''),
(M, "### Falla 4 · Ejecución que supera el SLA de frescura"),
(C, '''# Cómo se provoca: el pipeline termina a las 07:30 en vez de a las 05:xx; la lectura más reciente (23:45) queda con 7,75 h de retraso.
r = etl.evaluar_metricas("sched_2026-11-05_E9_recuperacion3", ahora="2026-11-01 07:30:00")
display(r)
display(u.sql("SELECT severidad, metrica, mensaje FROM etl_control.alerta WHERE metrica = 'frescura_horas' ORDER BY id DESC LIMIT 1"))
# Recuperación: se evalúa de nuevo a la hora normal de término (05:20) y la métrica vuelve a verde
t = time.time(); r2 = etl.evaluar_metricas("sched_2026-11-05_E9_recuperacion3", ahora="2026-11-01 05:20:00"); tiempos["SLA"] = round(time.time() - t, 1)
display(r2[r2.metrica == "frescura_horas"])'''),
(M, """## Registro de ejecuciones
`Leídas` = filas leídas en las extracciones; `Escritas` = filas que escribió `cargar_silver`; `Rechazadas` = filas a cuarentena en `validar_calidad`; `Estado` = *failed* si alguna tarea falló."""),
(C, '''ids = [c[0] for c in corridas]
reg = u.sql("""SELECT run_id, MIN(inicio)::timestamp(0) AS inicio, ROUND(EXTRACT(EPOCH FROM (MAX(fin)-MIN(inicio)))::numeric, 1) AS duracion_s,
       COALESCE(SUM(filas_leidas) FILTER (WHERE task_id LIKE 'extraer%%'), 0) AS leidas,
       COALESCE(SUM(filas_escritas) FILTER (WHERE task_id = 'cargar_silver'), 0) AS escritas,
       COALESCE(SUM(filas_rechazadas), 0) AS rechazadas,
       CASE WHEN bool_or(estado = 'failed') THEN 'failed' ELSE 'success' END AS estado
       FROM etl_control.auditoria_ejecucion WHERE run_id = ANY(:ids) GROUP BY run_id ORDER BY MIN(inicio)""", ids=ids)
reg.insert(0, "Ejecución", range(1, len(reg) + 1)); reg["Escenario"] = [dict(corridas)[r] for r in reg.run_id]
display(reg[["Ejecución", "Escenario", "inicio", "duracion_s", "leidas", "escritas", "rechazadas", "estado"]])
print("Detalle por tarea de una ejecución fallida:")
display(u.sql("SELECT task_id, filas_leidas, filas_escritas, filas_rechazadas, estado, left(mensaje_error, 90) AS error FROM etl_control.auditoria_ejecucion WHERE run_id = 'sched_2026-11-04_E6_falla2' ORDER BY id"))'''),
(M, """## Resumen de la simulación de fallas"""),
(C, '''def aud(run, task):
    x = u.sql("SELECT estado, left(mensaje_error, 100) m FROM etl_control.auditoria_ejecucion WHERE run_id=:r AND task_id=:t ORDER BY id DESC LIMIT 1", r=run, t=task)
    return x.iloc[0].to_dict() if len(x) else {}
sim = pd.DataFrame([
 ["1. API no disponible", "API simulada en modo error500 (puerto 8001)", "3 reintentos con espera; falla extraer_api; las otras extracciones siguen; alerta crítica; marca de agua sin avanzar",
  f"Sí: auditoría 'failed' ({aud('sched_2026-11-03_E4_falla1','extraer_api').get('m','')}) y alerta en etl_control.alerta", f"{tiempos['API']} s (relanzar con la API sana)"],
 ["2. Cambio de esquema en el CSV (columna renombrada)", "Se entrega activos_catalogo_v2_esquema_cambiado.csv (id_activo→codigo_activo, tipo→tipo_activo)", "extraer_activos falla con ErrorEsquema antes de cargar; Bronze/Silver de activos quedan intactos",
  f"Sí: validación de columnas contra el contrato ({aud('sched_2026-11-04_E6_falla2','extraer_activos').get('m','')[:70]}…)", f"{tiempos['CSV']} s (con el CSV original) · en producción: el productor restaura el esquema o publica la v2"],
 ["3. Lote con 30 % de lecturas negativas", "API en modo 'negativos' y relectura completa", "Rechazo > 5 % → LoteRetenido; no pasa a Silver ni a Gold; alerta crítica",
  f"Sí: validar_calidad 'failed' con tasa de rechazo {tasa_txt}; alerta con el motivo", f"{tiempos['Negativos']} s (releer con datos correctos; el UPSERT no duplica)"],
 ["4. Ejecución que supera el SLA de frescura", "Se evalúa a las 07:30 (retraso de 7,75 h)", "La métrica frescura_horas pasa a crítica (> 6,25 h) y envía alerta",
  "Sí: etl_control.metrica = 'critica' y alerta de frescura", f"{tiempos['SLA']} s (al medir de nuevo a la hora normal vuelve a 'ok'; en producción hay que acelerar la causa del retraso)"],
], columns=["Falla simulada", "Cómo se provoca", "Comportamiento esperado", "¿Se detectó? ¿Cómo?", "Tiempo de recuperación"])
display(sim)'''),
(M, """## Ejecución en Apache Airflow real
Se ejecuta el DAG con `airflow dags test` (si Airflow está disponible en este entorno; en Windows use WSL2 o Docker). Las alertas de frescura que aparecen en estas dos corridas son reales: Airflow mide contra el reloj de hoy y los datos de práctica terminan el 31/10/2026. Primero con la API sana y después con la API caída para ver los reintentos, la alerta y la no ejecución de las tareas posteriores."""),
(C, '''ok_af, salida = u.airflow_test("2026-11-10", env_extra={"HIDRO_RETRY_DELAY_SEG": "2"})
print(salida)'''),
(C, '''api500 = u.iniciar_api(modo="error500", puerto=8001)
ok_af, salida = u.airflow_test("2026-11-11", env_extra={"HIDRO_RETRY_DELAY_SEG": "2", "API_URL": "http://localhost:8001"})
u.detener_api(api500)
print(salida)
if ok_af:
    display(u.sql("SELECT task_id, estado, left(mensaje_error, 70) AS error FROM etl_control.auditoria_ejecucion WHERE run_id LIKE 'manual__2026-11-11%%' ORDER BY id"))
    display(u.sql("SELECT severidad, task_id, left(mensaje, 120) AS mensaje FROM etl_control.alerta WHERE run_id LIKE 'manual__2026-11-11%%'"))'''),
(M, """**Qué se observa en Airflow.** Con la API caída, `extraer_api` se intenta **4 veces** (la original y 3 reintentos, cada una con sus 3 llamadas HTTP), emite **una sola alerta** al fallar definitivamente (`on_failure_callback`) y las tareas posteriores **no se ejecutan** (`upstream_failed`). Las otras tres extracciones sí terminan."""),
(M, """## Paso 4 · Linaje operativo de `gold.lluvia_subcuenca_diaria`
Entradas y salidas de cada tarea, desde la fuente hasta el indicador Gold (tabla `etl_control.linaje`)."""),
(C, '''lin = u.sql("""SELECT task_id AS tarea, entrada, salida FROM etl_control.linaje WHERE run_id = 'sched_2026-11-01_E1' ORDER BY id""")
display(lin)
from diagramas import flujo_capas
ruta = flujo_capas("lab3_linaje_lluvia_subcuenca", [
    ("FUENTE", "fuentes", ["F3 API REST /lecturas", "   → extraer_api", "F4 estaciones.gpkg (32617)", "F5 subcuencas.shp (4326)", "   → extraer_geo"]),
    ("BRONZE", "bronze", ["bronze.lecturas_api", "bronze.estaciones", "bronze.subcuencas", "(+ _id_ejecucion, _hash_registro)"]),
    ("SILVER", "silver", ["validar_calidad → cuarentena", "silver.stg_lecturas_validas", "cargar_silver →", "silver.lecturas", "silver.estaciones (32617)", "silver.subcuencas (32617)"]),
    ("GOLD", "gold", ["construir_gold →", "gold.lluvia_subcuenca_diaria", "(ST_Within estación–subcuenca)", "reporte_calidad →", "etl_control.reporte_calidad"]),
], "Linaje operativo · gold.lluvia_subcuenca_diaria")
display(Image(str(ruta)))
print("Cada fila de Gold lleva _id_ejecucion: se puede volver a la auditoría y a Bronze de esa misma ejecución.")
display(u.sql("SELECT fecha, id_subcuenca, lluvia_acumulada_mm, _id_ejecucion FROM gold.lluvia_subcuenca_diaria ORDER BY fecha DESC, id_subcuenca LIMIT 3"))'''),
(M, """## Paso 5 · Métricas de observabilidad y alertas"""),
(C, '''obs = pd.DataFrame([
 ["Frescura", "retraso = hora de proceso − max(ts) en silver.lecturas", "≤ 6,25 h (dato de las 23:45 disponible antes de las 06:00)", "Crítica → correo y Teams al responsable del pipeline ✏️"],
 ["Volumen", "lecturas del último día completo en silver.lecturas", "3 500 – 4 200 por día (40 estaciones × 96)", "Crítica si queda fuera del rango → correo/Teams al responsable ✏️"],
 ["Duración", "máx. (fin − inicio) de las tareas de la ejecución", "≤ 600 s por tarea (execution_timeout 10 min)", "Advertencia → canal de Teams del equipo ✏️"],
 ["Tasa de rechazo", "filas a cuarentena ÷ filas leídas en validar_calidad", "≤ 2 % ok · 2–5 % advertencia · > 5 % crítica (lote retenido)", "Advertencia/Crítica → correo al responsable y al productor del dato ✏️"],
 ["Errores de tarea", "n.º de tareas con estado 'failed' en la ejecución", "0", "Crítica inmediata (on_failure_callback) → correo y Teams ✏️"],
], columns=["Métrica", "Cómo se mide", "Umbral / SLA", "Alerta: canal y destinatario"])
display(obs)
print("Valores medidos en la última ejecución normal:")
display(u.sql("SELECT metrica, valor, umbral, estado FROM etl_control.metrica WHERE run_id = 'sched_2026-11-05_E9_recuperacion3' ORDER BY id"))
print("Alertas emitidas durante el laboratorio:")
display(u.sql("SELECT severidad, COALESCE(task_id, metrica) AS origen, canal, COUNT(*) AS n FROM etl_control.alerta GROUP BY 1, 2, 3 ORDER BY 1, 2"))'''),
(C, '''u.detener_api(api)'''),
]
construir(celdas, "05_sesion3_lab3_orquestacion.ipynb")
