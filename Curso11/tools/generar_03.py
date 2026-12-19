from nb import construir, SETUP
M, C = "md", "code"
YAML = '''# Contrato de datos · Actividad 2.2 · Caso HidroDatos (versión completada por el equipo)
dataset: lecturas_hidromet
version: "1.0"
descripcion: Lecturas hidrometeorológicas cada 15 minutos de las estaciones de la cuenca (fuente F3, API REST).

productor:
  sistema: API de telemetría hidrometeorológica
  responsable: Área de hidrometeorología / telemetría   # ✏️ confirmar el nombre real del área o persona
  contacto: telemetria@ejemplo.org                      # ✏️ reemplazar por el contacto real

consumidores:
  - gold.lluvia_subcuenca_diaria (tablero de operaciones)
  - gold.disponibilidad_activos_diaria (indirecto: ubicación de activos por subcuenca)
  - Modelos de IA/ML y capas del SIG (cursos posteriores)

entrega:
  mecanismo: API REST · GET /lecturas?desde=&pagina=&limite=
  frecuencia: diaria, 05:00
  carga: incremental por marca de agua (campo ts)
  frescura_sla: datos del día anterior disponibles antes de las 06:00
  volumen_esperado_por_lote: entre 3 500 y 4 200 lecturas por día (40 estaciones × 96 lecturas = 3 840)

esquema:
  - campo: estacion_id
    tipo: string
    obligatorio: true
    regla: "patrón ^EST-[0-9]{3}$ y existente en silver.estaciones"
  - campo: ts
    tipo: timestamp (ISO 8601, hora local de Panamá)
    obligatorio: true
    regla: "no futura; múltiplo de 15 minutos"
  - campo: lluvia_mm
    tipo: decimal(6,1)
    obligatorio: true
    regla: "0 ≤ valor ≤ 200 mm por intervalo de 15 min; punto decimal (no coma)"
  - campo: nivel_m
    tipo: decimal(5,2)
    obligatorio: false
    regla: "0 ≤ valor ≤ 15 m; variación ≤ 1 m entre lecturas consecutivas"
  - campo: temp_c
    tipo: decimal(4,1)
    obligatorio: false
    regla: "10 ≤ valor ≤ 45 °C"

clave_unica: [estacion_id, ts]

calidad:
  criterio_aceptacion_lote: ≥ 98 % de registros válidos (publicar con advertencia entre 95 % y 98 %)
  accion_si_incumple: retener el lote (< 95 % válidos), enviar los rechazados a cuarentena y alertar al productor

gestion_de_cambios:
  aviso_previo: 10 días hábiles antes de cambiar el esquema
  canal: correo al equipo de datos y canal de Teams del pipeline
  compatibilidad: "agregar campos es compatible; renombrar o quitar campos requiere nueva versión"
'''
celdas = [
(M, """# Sesión 2 · Validación y Calidad de Datos en los Pipelines
Actividad 2.1 (caza de errores) y Actividad 2.2 (contrato de datos de F3). El Laboratorio No. 2 está en el notebook `04_lab2_validacion_calidad.ipynb`."""),
(C, SETUP),
(M, """## Actividad 2.1 · Caza de errores en un lote de lecturas
Extracto de F3 (`muestra_actividad_2_1.csv`). La estación **EST-099 no existe** en el catálogo F4."""),
(C, '''ruta = etl.DATOS_DIR / "F3_lecturas_api" / "muestra_actividad_2_1.csv"
muestra = pd.read_csv(ruta, dtype=str)
display(muestra)'''),
(M, """### Respuesta del equipo"""),
(C, '''esperado = {1: ("Ninguno (registro de referencia)", "—", "—", ""),
 2: ("Registro duplicado de la fila 1 (misma estación y mismo ts)", "Unicidad", "Clave única (estacion_id, ts): una lectura por estación y marca de tiempo", "R06"),
 3: ("Lluvia negativa (−4,0 mm): imposible físicamente", "Validez de rangos", "0 ≤ lluvia_mm ≤ 200 por intervalo de 15 min", "R09"),
 4: ("lluvia_mm vacía en un campo obligatorio", "Completitud", "lluvia_mm NOT NULL / no vacío", "R07"),
 5: ("Estación EST-099 inexistente en el catálogo F4", "Integridad referencial", "estacion_id debe existir en silver.estaciones", "R02"),
 6: ("Fecha futura (2027-01-15)", "Validez de rangos", "ts ≤ hora de proceso (no futura)", "R04"),
 7: ("Fecha en formato dd/mm/aaaa y lluvia con coma decimal ('7,5')", "Validez de formato", "ts en ISO 8601 y lluvia numérica con punto decimal", "R03,R08"),
 8: ("Pico imposible: lluvia 512 mm y temperatura 85 °C", "Validez de rangos", "0 ≤ lluvia_mm ≤ 200 y 10 ≤ temp_c ≤ 45", "R09,R11")}

# Verificación con Pandera: el extracto trae AAAA-MM-DD HH:MM; se lleva a ISO 8601 solo para evaluar el resto de reglas
m = muestra.drop(columns="n").copy()
corto = m["ts"].str.match(r"^\\d{4}-\\d\\d-\\d\\d \\d\\d:\\d\\d$")
m.loc[corto, "ts"] = m.loc[corto, "ts"].str.replace(" ", "T") + ":00"
r = vc.validar_lecturas(m, {f"EST-{i:03d}" for i in range(1, 41)}, ahora="2026-12-19")
detectado = r["fallas"].groupby("index")["regla_id"].apply(lambda s: ",".join(sorted(s))).to_dict()

filas = []
for n, (problema, dim, regla, ids) in esperado.items():
    det = detectado.get(n - 1, "")
    filas.append({"#": n, "Problema detectado": problema, "Dimensión de calidad": dim, "Regla de validación propuesta": regla,
                  "Regla(s) en el código": det or "—", "¿Pandera lo detecta?": ("Sí" if det == ids and ids else ("—" if not ids and not det else "REVISAR"))})
display(pd.DataFrame(filas))'''),
(M, """La columna **¿Pandera lo detecta?** confirma que cada problema encontrado a mano lo detecta la regla correspondiente del esquema de `validaciones_calidad.py`. Las filas 2 y 6 del extracto (EST-014 repetida y 2027) son los casos que una revisión visual deja pasar con más facilidad."""),
(M, """## Actividad 2.2 · Contrato de datos de la fuente F3
Un contrato fija lo que el productor se compromete a entregar y lo que el consumidor puede esperar. Se completa la plantilla `contrato_datos_lecturas.yaml` del curso.

> ✏️ El **responsable y el contacto del productor** son datos reales de su organización: reemplace los marcados."""),
(C, '''contrato = pd.DataFrame([
 ["Dataset / versión", "lecturas_hidromet · v1.0"],
 ["Productor (propietario del dato)", "API de telemetría hidrometeorológica · Área de hidrometeorología ✏️"],
 ["Consumidores", "gold.lluvia_subcuenca_diaria (tablero de operaciones); modelos IA/ML y SIG"],
 ["Frescura (SLA)", "Datos del día anterior disponibles antes de las 06:00"],
 ["Volumen esperado por lote", "3 500–4 200 lecturas por día (40 estaciones × 96 lecturas = 3 840)"],
 ["Criterio de aceptación del lote", "≥ 98 % de registros válidos; entre 95 % y 98 % se publica con advertencia"],
 ["Acción si se incumple", "Retener el lote (< 95 % válidos), cuarentena de rechazados y alerta al productor"],
 ["Canal de comunicación de cambios", "Aviso previo de 10 días hábiles por correo y canal de Teams del pipeline"],
], columns=["Elemento del contrato", "Definición del equipo"])
display(contrato)

esquema = pd.DataFrame([
 ["estacion_id", "texto (7)", "Sí", "Patrón EST-### y existente en F4", "Identificador de la estación"],
 ["ts", "timestamp ISO 8601", "Sí", "No futura; minutos múltiplo de 15", "Fecha y hora de la lectura (hora local de Panamá)"],
 ["lluvia_mm", "decimal(6,1)", "Sí", "0 a 200 mm por intervalo de 15 min; punto decimal", "Lluvia acumulada en el intervalo"],
 ["nivel_m", "decimal(5,2)", "No", "0 a 15 m; variación ≤ 1 m entre lecturas de 15 min", "Nivel del agua"],
 ["temp_c", "decimal(4,1)", "No", "10 a 45 °C", "Temperatura ambiente"],
], columns=["Campo", "Tipo", "¿Obligatorio?", "Dominio / rango válido", "Descripción"])
display(esquema)'''),
(M, """### Revisión entre pares
La observación del par debe escribirla **la persona que revise su contrato**. Se deja la autoevaluación del equipo y el espacio para el par.

| Criterio | Autoevaluación del equipo | Observación del par ✏️ | Ajuste realizado |
|---|---|---|---|
| Las reglas son medibles y verificables | Sí: cada regla es un rango, patrón o conteo y existe una regla `Rxx` en el código que la ejecuta | *(pendiente del par)* | |
| Los umbrales son realistas para el negocio | Se basan en el perfilado: 1,4 % de rechazo observado frente a retención sobre 5 % | *(pendiente del par)* | |
| Está claro qué pasa si el lote no cumple | Sí: < 95 % se retiene; 95–98 % se publica con advertencia; ambos alertan | *(pendiente del par)* | |

Se guarda el contrato completo en `docs/contrato_datos_lecturas.yaml`."""),
(C, f'''from pathlib import Path
destino = etl.RAIZ / "docs" / "contrato_datos_lecturas.yaml"
destino.write_text({YAML!r}, encoding="utf-8")
import yaml
c = yaml.safe_load(destino.read_text(encoding="utf-8"))
print("YAML válido · campos del esquema:", [x["campo"] for x in c["esquema"]], "· clave única:", c["clave_unica"])'''),
]
construir(celdas, "03_sesion2_actividades_calidad.ipynb")
