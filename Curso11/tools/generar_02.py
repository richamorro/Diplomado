from nb import construir, SETUP
M, C = "md", "code"
celdas = [
(M, """# Laboratorio No. 1 · Construcción de un pipeline ETL/ELT multifuente (20 %)
Pipeline con Python y SQL: **F1** (PostgreSQL, incremental), **F2** (CSV, completo), **F3** (API REST, incremental con `?desde=`), **F4** (GeoPackage) y **F5** (Shapefile) → Bronze → Silver → Gold.

El código completo está en [`src/etl_hidrodatos.py`](../src/etl_hidrodatos.py); aquí se ejecuta y se documentan las decisiones."""),
(C, SETUP),
(M, """## 1. Preparar la base
`01_crear_base_hidrodatos.sql` crea los esquemas `mant`, `bronze`, `silver`, `gold`, `quarantine` y `etl_control` (con `etl_control.watermark`). `sql/05_objetos_adicionales.sql` agrega las tablas de apoyo de los laboratorios 2 y 3 sin tocar los scripts del curso."""),
(C, '''etl.crear_objetos_adicionales()
etl.recargar_f1()          # equivale a 02_cargar_ordenes_trabajo.sql
etl.reiniciar_entorno()    # equivale a 04_reiniciar_entorno.sql
display(u.sql("""SELECT schema_name AS esquema FROM information_schema.schemata
                 WHERE schema_name IN ('mant','bronze','silver','gold','quarantine','etl_control') ORDER BY 1"""))
display(u.sql("SELECT * FROM etl_control.watermark ORDER BY fuente"))'''),
(M, """## 2–8. Extracción, Bronze, Silver, Gold, idempotencia, errores y marca de agua

| Paso | Dónde está en el código |
|---|---|
| 2. Extraer | `extraer_ordenes` (incremental `updated_at`), `extraer_activos` (completa), `extraer_api` (incremental `?desde=` con paginación y reintentos), `extraer_geo` (GeoPandas) |
| 3. Bronze | `agregar_columnas_tecnicas` (`_fuente`, `_fecha_ingesta`, `_id_ejecucion`, `_hash_registro`) y `cargar_bronze` (append sin transformar) |
| 4. Silver | `cargar_silver` + `SQL_SILVER_*`: tipos, estados homologados, deduplicación y reproyección a EPSG:32617 |
| 5. Gold | `construir_gold`: `disponibilidad_activos_diaria` y `lluvia_subcuenca_diaria` (unión espacial) |
| 6. Idempotencia | `INSERT … ON CONFLICT DO UPDATE` (Silver) y `DELETE + INSERT` por rango de fechas en una transacción (Gold) |
| 7. Errores | `try/except` en el decorador `tarea_auditada`, reintentos con espera exponencial y continuación controlada en `ejecutar_pipeline` |
| 8. Marca de agua | se actualiza al final de `cargar_silver`, **después** de confirmar la transacción |

### Ejecución 1 · carga inicial"""),
(C, '''api = u.iniciar_api()
rid1 = "lab1_ejecucion_1"
_, est1 = etl.ejecutar_pipeline(run_id=rid1)
for k, v in est1.items(): print(f"{k:16s}", v)
print()
display(u.sql("SELECT * FROM etl_control.watermark ORDER BY fuente"))'''),
(M, "### Capturas de las capas Bronze, Silver y Gold"),
(C, '''display(u.conteos("mant.ordenes_trabajo", "bronze.ordenes_trabajo", "bronze.activos_catalogo", "bronze.lecturas_api", "bronze.estaciones", "bronze.subcuencas",
                  "silver.ordenes_trabajo", "silver.activos", "silver.lecturas", "silver.estaciones", "silver.subcuencas",
                  "gold.disponibilidad_activos_diaria", "gold.lluvia_subcuenca_diaria"))
print("BRONZE · dato crudo + columnas técnicas")
display(u.sql("SELECT * FROM bronze.ordenes_trabajo LIMIT 3"))
print("SILVER · estados homologados")
display(u.sql("SELECT estado, COUNT(*) FROM silver.ordenes_trabajo GROUP BY 1 ORDER BY 2 DESC"))
print("SILVER · tipos de activo del catálogo (22 variantes → 8 tipos)")
display(u.sql("SELECT tipo_activo, COUNT(*) FROM silver.activos GROUP BY 1 ORDER BY 2 DESC"))
print("GOLD · lluvia por subcuenca")
display(u.sql("SELECT fecha, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones FROM gold.lluvia_subcuenca_diaria WHERE fecha='2026-10-31' ORDER BY id_subcuenca"))
print("GOLD · disponibilidad de activos")
display(u.sql("SELECT * FROM gold.disponibilidad_activos_diaria ORDER BY fecha DESC, id_activo LIMIT 5"))'''),
(M, """## Diagrama de flujo del pipeline del equipo
Objetos, transformaciones principales y patrón de carga por bloque."""),
(C, '''from diagramas import flujo_capas
ruta = flujo_capas("lab1_diagrama_pipeline", [
    ("FUENTES", "fuentes", ["F1 mant.ordenes_trabajo", "   incremental · updated_at", "F2 activos_catalogo.csv", "   completa", "F3 API /lecturas?desde=", "   incremental · ts · reintentos", "F4 estaciones.gpkg (32617)", "F5 subcuencas.shp (4326)"]),
    ("BRONZE", "bronze", ["ordenes_trabajo (append)", "activos_catalogo (reemplazo)", "lecturas_api (append, texto)", "estaciones, subcuencas", "   (reemplazo, CRS original)", "+ _fuente _fecha_ingesta", "  _id_ejecucion _hash_registro"]),
    ("SILVER", "silver", ["ordenes_trabajo · UPSERT id_orden", "   10 estados → 3", "activos · UPSERT id_activo", "   22 tipos → 8; sin duplicados", "lecturas · validadas (Lab 2)", "estaciones, subcuencas", "   → EPSG:32617, make_valid"]),
    ("GOLD", "gold", ["disponibilidad_activos_diaria", "   DELETE+INSERT por fechas", "   subcuenca vía estación", "lluvia_subcuenca_diaria", "   ST_Within estación–subcuenca", "   DELETE+INSERT por fechas"]),
], "Pipeline del equipo · Laboratorio No. 1")
display(Image(str(ruta)))'''),
(M, """## Mapeo de transformaciones por capa"""),
(C, '''mapeo = pd.DataFrame([
 ["silver.ordenes_trabajo", "Silver", "bronze.ordenes_trabajo", "UPPER(TRIM(estado)) → CERRADA / EN_PROCESO / ABIERTA; id_activo en mayúsculas; fecha_cierre nula si no está CERRADA o es anterior a la apertura", "id_orden · UPSERT"],
 ["silver.activos", "Silver", "bronze.activos_catalogo", "Quita 60 duplicados (prefiere 'Bomba' a 'BOMBA'); 22 variantes de tipo → 8 tipos; fecha ISO; criticidad normalizada", "id_activo · UPSERT"],
 ["silver.lecturas", "Silver", "bronze.lecturas_api → validar_calidad", "Texto → tipos; descarta lo que incumple reglas críticas (a cuarentena); anula nivel/temperatura imposibles", "(estacion_id, ts) · UPSERT"],
 ["silver.estaciones", "Silver", "bronze.estaciones", "Conserva EPSG:32617; geom nula si está en (0,0) (regla G04); activa → booleano", "estacion_id · UPSERT"],
 ["silver.subcuencas", "Silver", "bronze.subcuencas", "ST_Transform 4326 → 32617; ST_MakeValid + ST_Multi; calcula area_km2", "id_subcuenca · UPSERT"],
 ["gold.disponibilidad_activos_diaria", "Gold", "silver.ordenes_trabajo, activos, estaciones, subcuencas", "Abiertas/cerradas por activo y día; horas fuera de servicio (correctivos con cierre válido); subcuenca vía estación del activo", "(fecha, id_activo) · DELETE+INSERT por rango"],
 ["gold.lluvia_subcuenca_diaria", "Gold", "silver.lecturas, estaciones, subcuencas", "Unión espacial ST_Within; lluvia promedio por estación; nivel máximo; n.º de estaciones", "(fecha, id_subcuenca) · DELETE+INSERT por rango"],
], columns=["Objeto destino", "Capa", "Fuente(s)", "Transformación aplicada", "Clave / estrategia de carga"])
display(mapeo)'''),
(M, """## Pruebas de idempotencia
Se ejecuta el pipeline tres veces: **(1)** normal, **(2)** repetida con la **misma marca de agua** (se devuelve la marca a su valor inicial para releer las mismas 61 918 órdenes), y **(3)** después de insertar 10 órdenes nuevas y cerrar 25 en F1 (`03_simular_cambios_incrementales.sql`)."""),
(C, '''def ordenes_run(run_id):
    """Ejecuta solo F1 → Silver y devuelve (leídos, insertados, actualizados, total en destino, duplicados)."""
    e = etl.extraer_ordenes(run_id=run_id)
    s = etl.cargar_silver(run_id=run_id)
    tot = int(u.sql("SELECT COUNT(*) n FROM silver.ordenes_trabajo").n[0])
    dup = int(u.sql("SELECT COUNT(*) - COUNT(DISTINCT id_orden) n FROM silver.ordenes_trabajo").n[0])
    return e["leidas"], s["ordenes_insertadas"], s["ordenes_actualizadas"], tot, "Sí" if dup else "No"

filas = [("1 · Carga inicial", int(est1["extraer_ordenes"]["leidas"]), int(est1["cargar_silver"]["ordenes_insertadas"]),
          int(est1["cargar_silver"]["ordenes_actualizadas"]),
          int(u.sql("SELECT COUNT(*) n FROM silver.ordenes_trabajo").n[0]), "No")]
etl.actualizar_watermark("ordenes_trabajo", "1900-01-01")                # misma marca de agua que en la ejecución 1
filas.append(("2 · Repetida (misma marca de agua)", *ordenes_run("lab1_ejecucion_2")))
etl.simular_cambios_f1()                                                  # 10 nuevas + 25 cerradas
filas.append(("3 · Con 10 órdenes nuevas (+25 cerradas)", *ordenes_run("lab1_ejecucion_3")))
idem = pd.DataFrame(filas, columns=["Ejecución", "Registros leídos", "Insertados", "Actualizados", "Total en destino", "¿Duplicados?"])
display(idem)
display(u.sql("SELECT estado, COUNT(*) FROM silver.ordenes_trabajo GROUP BY 1 ORDER BY 1"))'''),
(M, """**Lectura.** La ejecución 2 relee las 61 918 órdenes pero **no inserta ninguna**: las actualiza sobre su clave (`ON CONFLICT`), por lo que el total no cambia. La ejecución 3 lee exactamente **35** registros (10 nuevos + 25 modificados) gracias a la marca de agua. Total = 61 918 + 10 = 61 928, sin duplicados.

Idempotencia de Gold: se reconstruye dos veces y el resultado es idéntico."""),
(C, '''etl.construir_gold(run_id="lab1_gold_a")
a = u.sql("SELECT COUNT(*) n, SUM(ordenes_abiertas+ordenes_cerradas) o FROM gold.disponibilidad_activos_diaria").iloc[0]
etl.construir_gold(run_id="lab1_gold_b")
b = u.sql("SELECT COUNT(*) n, SUM(ordenes_abiertas+ordenes_cerradas) o FROM gold.disponibilidad_activos_diaria").iloc[0]
print("Gold tras la 1.ª construcción:", dict(a), "| tras la 2.ª:", dict(b), "| idénticas:", a.equals(b))'''),
(M, """## Simulación de errores"""),
(C, '''import os, time
from pathlib import Path
res = {}
def estado_tarea(task):
    return u.sql("SELECT estado, mensaje_error FROM etl_control.auditoria_ejecucion WHERE task_id=:t ORDER BY id DESC LIMIT 1", t=task).iloc[0].to_dict()

# --- Falla 1 · la API (F3) responde con error 500 ---
api500 = u.iniciar_api(modo="error500", puerto=8001)
url0, esp0 = etl.API_URL, etl.API_ESPERA
etl.API_URL, etl.API_ESPERA = "http://localhost:8001", 1                      # espera corta para el ejercicio (1 s, 2 s)
t = time.time()
_, e = etl.ejecutar_pipeline(run_id="lab1_falla_api500")
res["API 500"] = (e["extraer_api"], round(time.time()-t, 1), {k: ("OK" if not str(v).startswith("FALL") else "FALLÓ") for k, v in e.items()})
etl.API_URL, etl.API_ESPERA = url0, esp0
u.detener_api(api500)
print("Resultado por tarea:", res["API 500"][2], "| duración total (s):", res["API 500"][1])
print("Error registrado:", estado_tarea("extraer_api"))'''),
(C, '''# --- Falla 2 · el archivo activos_catalogo.csv no existe ---
os.environ["F2_ARCHIVO"] = "no_existe.csv"
_, e = etl.ejecutar_pipeline(run_id="lab1_falla_csv")
del os.environ["F2_ARCHIVO"]
print({k: ("OK" if not str(v).startswith("FALL") else str(v)[:120]) for k, v in e.items()})
print("Error registrado:", estado_tarea("extraer_activos"))

# --- Falla 3 · un registro trae una fecha con formato inválido ---
muestra = pd.DataFrame([{"estacion_id": "EST-018", "ts": "03/10/2026 8:45", "lluvia_mm": "7,5", "nivel_m": "2.77", "temp_c": "27.3"},
                        {"estacion_id": "EST-018", "ts": "2026-10-03T09:00:00", "lluvia_mm": "1.2", "nivel_m": "2.80", "temp_c": "27.5"}])
r = vc.validar_lecturas(muestra, {"EST-018"}, ahora="2026-12-19")
print("\\nVálidos:", len(r["validos"]), "| Rechazados:", len(r["rechazados"]))
display(r["rechazados"])'''),
(C, '''# --- Falla 4 · se cae la conexión durante la carga a Silver ---
# Se fuerza el error dentro de la transacción de Silver DESPUÉS de haber insertado las órdenes.
etl.actualizar_watermark("ordenes_trabajo", "2026-10-31 12:00:00")           # fuerza a leer un lote de F1 (~1 400 filas)
wm_antes = etl.leer_watermark("ordenes_trabajo")
silver_antes = u.sql("SELECT COUNT(*) n, MAX(_id_ejecucion) r FROM silver.ordenes_trabajo").iloc[0].to_dict()
etl.extraer_ordenes(run_id="lab1_falla_silver")
sql_ok = etl.SQL_SILVER_LECTURAS
etl.SQL_SILVER_LECTURAS = "SELECT 1/0"                                       # simula la caída de la conexión a mitad de la carga
try:
    etl.cargar_silver(run_id="lab1_falla_silver")
except Exception as ex:
    print("cargar_silver falló:", type(ex).__name__)
etl.SQL_SILVER_LECTURAS = sql_ok
print("Marca de agua antes/después:", wm_antes, "→", etl.leer_watermark("ordenes_trabajo"), "(no avanzó)")
print("Filas de esa ejecución que quedaron en Silver:", int(u.sql("SELECT COUNT(*) n FROM silver.ordenes_trabajo WHERE _id_ejecucion='lab1_falla_silver'").n[0]), "(rollback completo)")
print("Auditoría:", estado_tarea("cargar_silver"))
# Recuperación: se reintenta la misma ejecución y la carga termina bien
r = etl.cargar_silver(run_id="lab1_falla_silver")
print("Reintento →", r["ordenes_insertadas"], "insertadas,", r["ordenes_actualizadas"], "actualizadas; marca de agua:", etl.leer_watermark("ordenes_trabajo"))'''),
(C, '''resumen = pd.DataFrame([
 ["La API (F3) responde con error 500", "Reintenta 3 veces con espera; si persiste, registra el error y continúa con F1, F2, F4 y F5",
  "Reintentó 3 veces (esperas de 1 s y 2 s en la prueba; 5 s y 10 s en producción). extraer_api quedó 'failed' con 'La API no respondió después de 3 intentos (HTTP 500)'; las otras 3 extracciones y las etapas posteriores terminaron OK, con 0 lecturas nuevas en ese lote",
  "El fallo queda en etl_control.auditoria_ejecucion y se envía la alerta. La marca de agua de F3 no avanza, así que la siguiente ejecución recupera esas lecturas. En Airflow, el DAG detiene las tareas posteriores"],
 ["El archivo activos_catalogo.csv no existe", "Falla solo F2, queda en auditoría y el resto sigue", "FileNotFoundError registrado en etl_control.auditoria_ejecucion; F1, F3, F4 y F5 cargaron",
  "Se alerta al responsable; Bronze de F2 conserva la carga anterior"],
 ["Un registro trae una fecha con formato inválido", "El registro va a cuarentena y el resto del lote sigue", "La fecha '03/10/2026 8:45' se rechazó por R03 (no ISO 8601) junto a R08 (decimal con coma)",
  "El válido pasó; el rechazado queda en quarantine con su motivo para corregirse en origen"],
 ["Se cae la conexión durante la carga a Silver", "Todo o nada: rollback completo y marca de agua sin avanzar", "Rollback total (0 filas de la ejecución en Silver); marca de agua sin cambios; auditoría 'failed'",
  "Se reintenta la misma ejecución: carga completa y recién entonces avanza la marca de agua"],
], columns=["Falla provocada", "Comportamiento esperado", "Comportamiento observado", "Ajuste realizado"])
display(resumen)'''),
(C, '''u.detener_api(api)'''),
(M, """## Reflexión y hallazgos
**¿Qué desafíos encontró al implementar la carga incremental y la idempotencia? ¿Cómo los resolvió?**

1. **Fechas futuras en la API.** F3 entrega 12 lecturas de 2027. Si la marca de agua fuera `max(ts)`, quedaría adelantada y se perderían los datos reales hasta 2027. Se calcula solo sobre `ts ≤ ahora` y válido, y las fechas futuras se rechazan (R04).
2. **Cuándo avanzar la marca de agua.** Si avanza antes de terminar Silver y la carga falla, se pierden datos. Se actualiza **después** del `COMMIT` de Silver (prueba de la falla 4).
3. **Estado escrito de 10 formas.** Había que homologarlo en Silver antes de contar abiertas y cerradas.
4. **Reintentos que duplican Bronze.** `cargar_bronze` borra primero las filas de ese mismo `_id_ejecucion`, así un reintento no duplica.
5. **Idempotencia en Gold.** `DELETE + INSERT` por rango en una sola transacción; reconstruir dos veces da el mismo resultado.

> **Evidencia entregable:** código en Git (`src/`, `dags/`, `sql/`), este notebook con el diagrama, mapeo, tabla de idempotencia, simulación de errores y las consultas a Bronze, Silver y Gold."""),
]
construir(celdas, "02_lab1_pipeline_multifuente.ipynb")
