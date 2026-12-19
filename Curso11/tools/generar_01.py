from nb import construir, SETUP
M, C = "md", "code"
celdas = [
(M, """# Sesión 1 · Diseño e Implementación Avanzada de Procesos ETL/ELT
**Curso 11 · Procesos ETL/ELT Avanzados y Calidad de Datos** · Caso integrador HidroDatos

Actividades 1.1 (diagnóstico), 1.2 (¿ETL o ELT?) y 1.3 (perfilado de fuentes).

> ⚠️ **Actividad 1.1 es personal.** Las respuestas técnicas son una propuesta; el conversatorio sobre *su* organización debe ajustarlo usted (marcado con ✏️)."""),
(C, SETUP),
(M, """## Actividad 1.1 · Evaluación diagnóstica y conversatorio inicial (0 %)

**1. ¿Diferencia principal entre ETL y ELT? ¿Cuándo usaría cada uno?**
En **ETL** los datos se transforman *antes* de cargarse, en un motor intermedio; en **ELT** se cargan primero crudos y se transforman *dentro* del destino (data warehouse/lakehouse). ETL conviene cuando hay que depurar, enmascarar o reducir datos antes de almacenarlos (datos personales, destino costoso o poco potente). ELT conviene cuando el destino es potente y escalable, se quiere conservar el dato crudo para reprocesar y el esquema de origen cambia con frecuencia.

**2. ¿Qué es CDC y qué problema resuelve frente a una carga completa?**
*Change Data Capture* captura solo los cambios (inserciones, actualizaciones y borrados) leyendo normalmente el log de transacciones del origen. Evita releer toda la tabla, reduce carga y latencia y es la única opción incremental que detecta **borrados**, que la marca de agua no ve.

**3. Tres formatos geoespaciales y qué es un CRS.**
Shapefile (`.shp`), GeoPackage (`.gpkg`) y GeoJSON (también GeoTIFF para ráster). Un **CRS** (sistema de referencia de coordenadas) define cómo las coordenadas se ubican en la Tierra: datum, proyección y unidades (p. ej., EPSG:4326 grados geográficos; EPSG:32617 UTM zona 17N en metros).

**4. ¿Qué significa que un pipeline sea idempotente? Ejemplo.**
Ejecutarlo una o varias veces con la misma entrada deja el destino en el mismo estado, sin duplicados. Ejemplo: cargar con `INSERT ... ON CONFLICT (id_orden) DO UPDATE` en lugar de `INSERT` simple; repetir la carga actualiza las mismas filas.

**5. Herramientas de integración u orquestación conocidas.**
✏️ *Complete con las que usted ha utilizado.* Referencia del curso: Apache Airflow (orquestación), Pandas/GeoPandas (transformación), SQLAlchemy y PostgreSQL/PostGIS (carga), Pandera/Great Expectations (calidad).

### Conversatorio · Principales problemas de integración en su organización ✏️
Propuesta provisional (reemplácela por su caso real):

| # | Problema | Impacto |
|---|---|---|
| 1 | Fuentes heterogéneas (hojas de cálculo, base de datos, geoespaciales) consolidadas a mano | Horas de trabajo repetitivo y errores de copia |
| 2 | Errores de calidad (duplicados, valores fuera de rango, CRS distintos) sin validación | Indicadores no confiables para la dirección |
| 3 | Sin trazabilidad: no queda registro de qué se cargó ni cuándo | Imposible auditar o reprocesar una fecha |"""),
(M, """## Actividad 1.2 · ¿ETL o ELT? Decisiones de diseño por escenario

| Escenario | ¿ETL o ELT? | Patrón de carga | Justificación |
|---|---|---|---|
| *Ej. Catálogo de activos (F2): CSV de 1 500 filas, reemplazo semanal* | *ELT* | *Completa (sobrescribir)* | *Volumen bajo y sin campo de control; reemplazar todo es simple e idempotente.* |
| **a.** Órdenes de trabajo (F1): 2 millones de registros que cambian de estado después de creados | **ELT** | **Incremental por marca de agua** (`updated_at`) con UPSERT | Volumen alto: releer todo es costoso. Existe campo de control y los cambios son actualizaciones, que el UPSERT aplica. Cargar crudo a Bronze y transformar en SQL aprovecha el motor de la base. |
| **b.** Lecturas de 40 estaciones cada 15 min desde una API con filtro por fecha (`?desde=`) | **ELT** | **Incremental por marca de agua** (`ts`) | La API filtra por fecha, así que solo se pide lo nuevo. Se guarda el dato tal cual llegó (Bronze) y se valida en Silver, lo que permite reprocesar sin volver a la API. |
| **c.** Datos de contratistas con información personal que no puede almacenarse sin enmascarar | **ETL** | **Completa** (volumen pequeño) con enmascaramiento previo | El dato personal no debe aterrizar sin protección en ninguna capa; se transforma (enmascara/seudonimiza) *antes* de cargar. Si hubiera campo de control, sería incremental. |
| **d.** Registros JSON de sensores con esquema que cambia con frecuencia y se exploran antes de modelarse | **ELT** | **Incremental append-only** (JSON crudo en `JSONB`) | Cargar crudo tolera el cambio de esquema y permite explorar y modelar después sin perder datos. |
| **e.** Sistema de mantenimiento que expone el log de transacciones y requiere capturar también los borrados | **ELT** | **CDC** | Solo CDC ve los borrados; se aplican al destino (marca de borrado lógico o DELETE) usando el log del origen. |

### Síntesis del equipo

| Criterio | ETL | ELT |
|---|---|---|
| ¿Dónde se transforma? | En un motor intermedio, antes de cargar | Dentro del destino (BD/lakehouse), después de cargar |
| Ventaja principal | Solo se almacena dato limpio y protegido; útil con datos sensibles | Conserva el crudo, escala con el destino y se puede reprocesar sin volver a la fuente |
| Riesgo o limitación | El motor intermedio puede ser cuello de botella y, si falla, hay que re-extraer | Almacena dato sin depurar (costo, seguridad) si no se gobierna bien |
| Úselo cuando… | Hay datos personales/sensibles, reglas pesadas previas o destino limitado | El destino es potente, el esquema cambia o se necesita auditar el dato crudo |

> **Pregunta guía:** si una transformación falla, ¿qué enfoque permite reprocesar sin volver a extraer de la fuente?
> **ELT.** El dato crudo ya está en Bronze, así que se corrige la transformación y se vuelve a ejecutar Silver; en este pipeline eso se hace con `_id_ejecucion` y UPSERT."""),
(M, """## Actividad 1.3 · Perfilado de fuentes del caso
Se cargan las cinco fuentes y se obtiene su perfil. F1 vive en PostgreSQL (`mant.ordenes_trabajo`), F2 es un CSV, F3 es la API simulada, F4 un GeoPackage y F5 un Shapefile."""),
(C, '''import geopandas as gpd, requests
D = etl.DATOS_DIR
api = u.iniciar_api()                                    # API simulada en el puerto 8000

def perfil(df, clave):
    return {"filas": len(df), "columnas": df.shape[1],
            "max_%_nulos": round(df.isna().mean().max() * 100, 1),
            "duplicados_clave": int(df.duplicated(subset=clave).sum())}

ordenes = u.sql("SELECT * FROM mant.ordenes_trabajo")
activos = pd.read_csv(D / "F2_activos" / "activos_catalogo.csv", dtype=str)
lecturas = pd.DataFrame(requests.get("http://localhost:8000/lecturas", params={"limite": 10000, "pagina": 1}).json()["datos"])
r = requests.get("http://localhost:8000/lecturas", params={"limite": 10000}).json()
lecturas = pd.concat([pd.DataFrame(requests.get("http://localhost:8000/lecturas", params={"limite": 10000, "pagina": p}).json()["datos"])
                      for p in range(1, r["total_paginas"] + 1)], ignore_index=True)
est = gpd.read_file(D / "F4_estaciones" / "estaciones.gpkg")
subc = gpd.read_file(D / "F5_subcuencas" / "subcuencas.shp")
u.detener_api(api)

print("F1", perfil(ordenes, ["id_orden"]))
print("F2", perfil(activos, ["id_activo"]))
print("F3", perfil(lecturas, ["estacion_id", "ts"]), "| páginas:", r["total_paginas"])
print("F4", perfil(est, ["estacion_id"]), "| CRS:", est.crs, "| geometrías inválidas:", int((~est.is_valid).sum()),
      "| puntos en (0,0):", int(((est.geometry.x == 0) & (est.geometry.y == 0)).sum()))
print("F5", perfil(subc, ["id_subcuen"]), "| CRS:", subc.crs, "| geometrías inválidas:", int((~subc.is_valid).sum()))'''),
(C, '''# Hallazgos adicionales que justifican las decisiones de diseño
print("F1 formas de escribir el estado:", ordenes.estado.nunique(), "→", sorted(ordenes.estado.unique()))
print("F1 órdenes cerradas sin fecha de cierre:", int((ordenes.estado.str.upper().str.startswith("CERR") & ordenes.fecha_cierre.isna()).sum()),
      "| cierre anterior a la apertura:", int((ordenes.fecha_cierre < ordenes.fecha_apertura).sum()))
print("F1 id_activo que no existen en el catálogo:", sorted(set(ordenes.id_activo.str.upper()) - set(activos.id_activo.str.upper())))
print("F2 variantes de 'tipo':", activos.tipo.nunique(), "| duplicados por id_activo:", int(activos.id_activo.duplicated().sum()))
ts = lecturas.ts.astype(str)
print("F3 ts en formato no ISO:", int((~ts.str.match(r"^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d$")).sum()),
      "| lluvia negativa:", int((pd.to_numeric(lecturas.lluvia_mm, errors="coerce") < 0).sum()),
      "| lluvia vacía:", int(lecturas.lluvia_mm.isna().sum()),
      "| estaciones fuera del catálogo:", sorted(set(lecturas.estacion_id) - set(est.estacion_id)))'''),
(M, "### Tabla de perfil de las fuentes"),
(C, '''perfil_tabla = pd.DataFrame([
    ["F1 Órdenes", len(ordenes), "id_orden", round(ordenes.isna().mean().max()*100,1), int(ordenes.id_orden.duplicated().sum()), "N/A",
     "Incremental por marca de agua (updated_at) + UPSERT", "bronze.ordenes_trabajo (append)"],
    ["F2 Activos", len(activos), "id_activo", round(activos.isna().mean().max()*100,1), int(activos.id_activo.duplicated().sum()), "N/A",
     "Completa (sin campo de control)", "bronze.activos_catalogo (reemplazo)"],
    ["F3 Lecturas", len(lecturas), "estacion_id + ts", round(lecturas.isna().mean().max()*100,1), int(lecturas.duplicated(["estacion_id","ts"]).sum()), "N/A",
     "Incremental por marca de agua (ts, ?desde=)", "bronze.lecturas_api (append)"],
    ["F4 Estaciones", len(est), "estacion_id", round(est.drop(columns="geometry").isna().mean().max()*100,1), int(est.estacion_id.duplicated().sum()),
     f"{est.crs.to_string()} · inválidas {int((~est.is_valid).sum())} · (0,0): 1", "Completa (mensual, 40 puntos)", "bronze.estaciones (reemplazo)"],
    ["F5 Subcuencas", len(subc), "id_subcuen", round(subc.drop(columns='geometry').isna().mean().max()*100,1), int(subc.id_subcuen.duplicated().sum()),
     f"{subc.crs.to_string()} · inválidas {int((~subc.is_valid).sum())}", "Completa (anual, 12 polígonos)", "bronze.subcuencas (reemplazo)"],
], columns=["Fuente", "Filas", "Clave", "% nulos (máx.)", "Duplicados", "CRS / geometrías", "Patrón de carga", "Destino Bronze"])
display(perfil_tabla)'''),
(M, "### Boceto del flujo: fuente → Bronze → Silver → Gold"),
(C, '''from diagramas import flujo_capas
ruta = flujo_capas("flujo_etl_elt_hidrodatos", [
    ("FUENTES", "fuentes", ["F1 PostgreSQL mant.ordenes_trabajo", "F2 CSV activos (semanal)", "F3 API REST lecturas", "F4 GeoPackage estaciones", "F5 Shapefile subcuencas"]),
    ("BRONZE", "bronze", ["Dato crudo + columnas técnicas", "_fuente, _fecha_ingesta,", "_id_ejecucion, _hash_registro", "F1 append · F3 append", "F2, F4, F5 reemplazo", "F4 CRS 32617 · F5 CRS 4326"]),
    ("SILVER", "silver", ["Tipos y estados homologados", "Deduplicación por clave", "Reglas de calidad + cuarentena", "UPSERT idempotente", "Geometrías → EPSG:32617"]),
    ("GOLD", "gold", ["disponibilidad_activos_diaria", "lluvia_subcuenca_diaria", "Unión espacial estación–subcuenca", "Reemplazo por rango de fechas"]),
], "Flujo ETL/ELT multifuente · caso HidroDatos")
display(Image(str(ruta)))'''),
(M, """> **Pregunta guía:** ¿qué hallazgo del perfilado le obliga a cambiar el diseño que imaginó antes de ver los datos?
>
> Tres: **(1)** las `lecturas` traen **fechas futuras (2027) y formatos de fecha mixtos**, así que la marca de agua no puede ser el `max(ts)` bruto —se calcula solo sobre fechas ≤ ahora—; **(2)** F4 y F5 usan **CRS distintos** (32617 vs 4326), por lo que Bronze conserva el CRS original y Silver reproyecta; **(3)** el estado de las órdenes tiene **10 formas de escribirse**, lo que obliga a homologarlo en Silver antes de contar abiertas/cerradas."""),
]
construir(celdas, "01_sesion1_diagnostico_etl_elt.ipynb")
