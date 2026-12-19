from nb import construir, SETUP
M, C = "md", "code"
celdas = [
(M, """# Laboratorio No. 2 · Validación y calidad de datos en el pipeline (20 %)
Reglas de calidad (esquema, nulos, duplicados, rangos, integridad referencial y geometrías) entre Bronze y Silver, **zona de cuarentena** y **reporte de calidad** del lote.

Código: [`src/validaciones_calidad.py`](../src/validaciones_calidad.py) (reglas Pandera y geoespaciales) y `validar_calidad()` / `reporte_calidad()` en [`src/etl_hidrodatos.py`](../src/etl_hidrodatos.py)."""),
(C, SETUP),
(C, '''# Se parte de un entorno limpio y se ejecuta el pipeline completo con una "hora de proceso" simulada:
# el DAG corre a las 05:00 del 1 de noviembre de 2026 sobre el lote de octubre.
etl.crear_objetos_adicionales(); etl.recargar_f1(); etl.reiniciar_entorno()
api = u.iniciar_api()
RUN = "lab2_lote_octubre"
_, est = etl.ejecutar_pipeline(run_id=RUN, ahora="2026-11-01 05:00:00")
u.detener_api(api)
for k, v in est.items(): print(f"{k:16s}", v)'''),
(M, """## 1–2. Matriz de reglas de calidad y severidad
17 reglas (12 sobre lecturas y **5 geoespaciales**; el cuaderno pedía al menos 8, 2 de ellas geoespaciales), basadas en el contrato de la Actividad 2.2.
**Crítica** = el registro va a cuarentena y no pasa a Silver. **Advertencia** = pasa a Silver y queda registrada."""),
(C, '''res = u.sql("""SELECT regla_id, fallas, evaluados FROM etl_control.calidad_resultado WHERE run_id = :r AND nivel = 'regla'""", r=RUN)
matriz = vc.REGLAS_DF.merge(res, on="regla_id", how="left")
matriz = matriz.rename(columns={"regla_id": "#", "campo": "Campo", "tipo": "Tipo de validación", "criterio": "Criterio de aceptación",
                                "severidad": "Severidad", "accion": "Acción si falla", "fallas": "N.º fallas", "evaluados": "Evaluados"})
display(matriz[["#", "Campo", "Tipo de validación", "Criterio de aceptación", "Severidad", "Acción si falla", "N.º fallas", "Evaluados"]])'''),
(M, """Notas sobre el conteo: **R03 = 40** son las fechas en formato `dd/mm/aaaa hh:mm`; **R06 = 250** son las copias duplicadas (se conserva la primera); **R09 = 162** suma 150 lluvias negativas y 12 valores sobre 200 mm. **G02** cuenta los 12 polígonos de F5 reproyectados (de EPSG:4326 a 32617); F4 ya venía en 32617."""),
(M, """## 3. Implementación en el pipeline (Pandera, validación completa / *lazy*)
Cada `Check` lleva el id de la regla en su nombre, de modo que cada falla se atribuye a la regla correcta. Con `lazy=True` se recogen **todas** las fallas del lote y no solo la primera."""),
(C, '''import inspect
print(inspect.getsource(vc.construir_esquema))'''),
(M, """## 4. Zona de cuarentena
`quarantine.lecturas_rechazadas` guarda el **registro original** (JSON), la **regla incumplida**, el **motivo**, `_id_ejecucion` y la **fecha**. Un índice único evita registrar dos veces la misma lectura por la misma regla."""),
(C, '''display(u.sql("SELECT id, registro_original, regla, motivo, _id_ejecucion, fecha::timestamp(0) AS fecha FROM quarantine.lecturas_rechazadas ORDER BY id LIMIT 5"))
display(u.sql("SELECT regla, COUNT(*) AS registros FROM quarantine.lecturas_rechazadas GROUP BY 1 ORDER BY 2 DESC"))
tot = int(u.sql("SELECT COUNT(*) n FROM quarantine.lecturas_rechazadas").n[0])
print(f"Registros rechazados: {tot} ({tot/53962:.2%} de 53 962 lecturas)")'''),
(M, """## 5. Validaciones geoespaciales (F4 y F5)"""),
(C, '''import geopandas as gpd
est4 = gpd.read_postgis("SELECT * FROM bronze.estaciones", etl.engine, geom_col="geometry")
sub5 = gpd.read_postgis("SELECT * FROM bronze.subcuencas", etl.engine, geom_col="geometry")
geo = vc.validar_geometrias(est4, sub5)
print("CRS de origen:", geo["crs_origen"], "→ CRS de trabajo EPSG:32617")
print("Subcuencas reproyectadas:", geo["reproyectadas"]["subcuencas"], "| geometrías inválidas corregidas con make_valid():", geo["corregidas"])
display(geo["hallazgos"])'''),
(C, '''h = geo["hallazgos"]
def ids(regla): return ", ".join(h[h.regla == regla].id_objeto) or "—"
geo_tabla = pd.DataFrame([
 ["Validez de la geometría", "subcuencas.geometry.is_valid; corrección con make_valid()", int((~sub5.geometry.is_valid).sum()), f"Corregida con make_valid() y registrada ({ids('G01')})"],
 ["CRS esperado (EPSG:32617)", "gdf.crs.to_epsg() == 32617; F4 ya cumple, F5 viene en 4326", geo["reproyectadas"]["subcuencas"], "F5 reproyectada con to_crs(32617) / ST_Transform"],
 ["Dentro del área de la cuenca", "est.within(subcuencas.union_all())", int((h.regla == "G03").sum()), f"Estación {ids('G03')} queda fuera; se conserva en Silver pero la unión espacial la excluye de Gold"],
 ["Solapamientos entre subcuencas", "intersección de pares de polígonos con área > 0,5 km²", int((h.regla == "G05").sum()), f"Pares {ids('G05')}; se registra (advertencia). Se comprobó que ninguna estación cae en un solape: las 38 estaciones válidas pertenecen a una sola subcuenca, así que no hay doble conteo"],
 ["Coordenadas nulas o en (0,0)", "geometry.isna() | (x == 0 & y == 0)", int((h.regla == "G04").sum()), f"Estación {ids('G04')}: geom anulada en Silver y registrada"],
], columns=["Validación", "Cómo se verifica", "Registros afectados", "Acción tomada"])
display(geo_tabla)
display(u.sql("SELECT objeto, id_objeto, regla, motivo FROM quarantine.geometrias_rechazadas ORDER BY regla, id_objeto"))'''),
(M, """### Comprobación del efecto en Gold
La estación fuera de la cuenca y la de (0,0) no deben aportar a ninguna subcuenca."""),
(C, '''display(u.sql("SELECT estacion_id, geom IS NULL AS geom_nula FROM silver.estaciones WHERE estacion_id IN ('EST-038','EST-040') ORDER BY 1"))
display(u.sql("SELECT SUM(n_estaciones) AS estaciones_en_gold_un_dia, COUNT(*) AS subcuencas FROM gold.lluvia_subcuenca_diaria WHERE fecha = '2026-10-31'"))
print("Estaciones con geometría válida dentro de alguna subcuenca: 38 de 40; SC-07 queda con área válida tras make_valid.")'''),
(M, """### Cómo se reprocesan los registros de cuarentena una vez corregidos
Se demuestra con las **40 lecturas rechazadas por formato** (R03/R08: fecha `dd/mm/aaaa` y coma decimal): se corrigen, se **vuelven a validar con las mismas reglas** y se cargan a Silver con UPSERT, marcándolas `reprocesado = TRUE`."""),
(C, '''q = u.sql("SELECT id, registro_original FROM quarantine.lecturas_rechazadas WHERE regla = 'R03,R08' AND NOT reprocesado")
crudo = pd.DataFrame(list(q.registro_original))
print("Antes (cuarentena):"); display(crudo.head(3))
corr = crudo.copy()
corr["ts"] = pd.to_datetime(corr["ts"], format="%d/%m/%Y %H:%M").dt.strftime("%Y-%m-%dT%H:%M:%S")
corr["lluvia_mm"] = corr["lluvia_mm"].str.replace(",", ".", regex=False)
print("Después (corregido):"); display(corr.head(3))
estaciones = set(u.sql("SELECT estacion_id FROM bronze.estaciones").estacion_id)
rv = vc.validar_lecturas(corr, estaciones, ahora="2026-11-01 05:00:00")
print("Re-validación → válidos:", len(rv["validos"]), "| rechazados otra vez:", len(rv["rechazados"]))
antes = int(u.sql("SELECT COUNT(*) n FROM silver.lecturas").n[0])
with etl.engine.begin() as cx:
    ins, act = etl.upsert_df(cx, rv["validos"].assign(_id_ejecucion="reproceso_cuarentena"), "lecturas", ["estacion_id", "ts"])
    cx.execute(etl.text("UPDATE quarantine.lecturas_rechazadas SET reprocesado = TRUE WHERE id = ANY(:ids)"), {"ids": [int(i) for i in q.id]})
print(f"silver.lecturas: {antes} → {int(u.sql('SELECT COUNT(*) n FROM silver.lecturas').n[0])} (insertadas {ins}, actualizadas {act})")
display(u.sql("SELECT reprocesado, COUNT(*) FROM quarantine.lecturas_rechazadas GROUP BY 1"))'''),
(M, """## 6. Reporte de calidad del lote
`% calidad = registros válidos ÷ total × 100`. Estado: **verde** si cumple el umbral; **amarillo** si queda hasta 2 puntos por debajo; **rojo** en otro caso. Para *Oportunidad* se muestra el retraso en horas (no un porcentaje).
Los valores corresponden al lote procesado (antes del reproceso de cuarentena de arriba)."""),
(C, '''rep = u.sql("SELECT dimension, reglas, total, validos, pct, umbral, estado FROM etl_control.reporte_calidad WHERE run_id = :r", r=RUN)
orden = ["Completitud", "Unicidad", "Validez de rangos", "Validez de formato", "Integridad referencial", "Oportunidad (frescura)", "Validez geoespacial"]
rep["o"] = rep.dimension.map(orden.index); rep = rep.sort_values("o").drop(columns="o")
rep["pct"] = rep.apply(lambda r: f"{float(r.pct):.1f} h" if r.dimension.startswith("Oportunidad") else f"{float(r.pct):.2f} %", axis=1)
rep.columns = ["Dimensión", "Regla(s) asociada(s)", "Total registros", "Válidos", "% calidad", "Umbral", "Estado"]
display(rep)
print("Decisión registrada por el pipeline:", u.sql("SELECT DISTINCT decision FROM etl_control.reporte_calidad WHERE run_id = :r", r=RUN).decision[0])
import glob; print("Reporte CSV:", [p.split("/")[-1] for p in glob.glob(str(etl.REPORTES_DIR / "reporte_calidad_lab2*.csv"))])'''),
(M, """### Decisión sobre el lote
☐ Publicar en Gold  ☑ **Publicar con advertencia**  ☐ Retener el lote

**Justificación.** Ninguna dimensión de lecturas está en rojo por contenido: la tasa de rechazo es **1,41 %** (760 de 53 962), bajo el 5 % que obligaría a retener, y los rechazados ya están en cuarentena y no llegan a Gold. Unicidad (99,54 %) e integridad referencial (99,82 %) quedan en **amarillo** porque su umbral es 100 %: son las 250 copias duplicadas y las 96 lecturas de la estación inexistente EST-099, ya aisladas. Dos dimensiones están en **rojo** y se publican con advertencia por razones distintas:

- **Validez geoespacial (94,23 %: 3 de 52 objetos).** La subcuenca SC-07 se corrigió con `make_valid()`, la estación EST-040 en (0,0) tiene geometría nula y EST-038 está fuera de la cuenca: Gold las excluye, pero hay que corregir F4 y F5 en origen.
- **Oportunidad (5,2 h > 2 h).** Es **estructural**: el DAG corre a las 05:00 sobre datos hasta las 23:45 del día anterior, por lo que el retraso mínimo es ~5 h. El umbral de 2 h no es alcanzable con una ejecución diaria; hay que ajustar el SLA (el contrato dice «antes de las 06:00») o ejecutar con más frecuencia.

## Reflexión y hallazgos
**¿Qué errores de calidad aparecieron con mayor frecuencia? ¿Qué mejora propondría al productor?**

1. **Duplicados exactos (250)** y **lluvias vacías (200)** o **negativas (150)** son los más frecuentes. Propuesta: la API debería garantizar unicidad de `(estacion_id, ts)` y no emitir `null` ni valores negativos: usar un código de «sin dato» explícito.
2. **Formatos mixtos (40):** fechas `dd/mm/aaaa` y coma decimal. Propuesta: publicar siempre ISO 8601 y punto decimal, y versionar el contrato antes de cambiar el formato.
3. **Fechas futuras (12) y estación inexistente (EST-099, 96 lecturas):** posible señal de un reloj o un catálogo desfasado en el sensor (no se verificó la causa). Propuesta: validar la estación contra el catálogo en origen y sincronizar relojes.
4. **Geometrías:** corregir la auto-intersección de SC-07, el punto (0,0) de EST-040 y la ubicación de EST-038 en la fuente, y unificar el CRS de F4 y F5.

> **Evidencia entregable:** matriz de reglas, código de validación, tabla de cuarentena con registros, validaciones geoespaciales y reporte de calidad con la decisión sobre el lote."""),
]
construir(celdas, "04_lab2_validacion_calidad.ipynb")
