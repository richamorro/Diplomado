"""
validaciones_calidad.py · Laboratorio No. 2 (caso HidroDatos)

Matriz de reglas de calidad traducida a Pandera (validación completa / lazy) y validaciones
geoespaciales con GeoPandas/Shapely. El módulo no se conecta a la base de datos: recibe DataFrames
y devuelve resultados, de modo que se puede probar en un notebook y reutilizar desde el pipeline.

Criterio de severidad
    Crítica      el registro va a cuarentena y NO pasa a Silver.
    Advertencia  el registro pasa a Silver, el hallazgo queda registrado (y el valor dudoso se anula
                 cuando es un rango físico imposible).
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import shapely

try:                                   # pandera >= 0.24 recomienda este import
    import pandera.pandas as pa
    from pandera.pandas import Check, Column, DataFrameSchema
except ImportError:                    # versiones anteriores
    import pandera as pa
    from pandera import Check, Column, DataFrameSchema

COLUMNAS_LECTURAS = ["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"]
FORMATO_TS = "%Y-%m-%dT%H:%M:%S"
CRS_TRABAJO = 32617

REGLAS = [
    # id, campo, tipo de validación, criterio de aceptación, severidad, acción, dimensión
    ("R01", "estacion_id", "Formato", "Patrón EST-### (3 dígitos)", "Crítica", "Cuarentena", "Validez de formato"),
    ("R02", "estacion_id", "Integridad referencial", "Existe en el catálogo de estaciones (F4)", "Crítica", "Cuarentena", "Integridad referencial"),
    ("R03", "ts", "Formato", "Fecha-hora ISO 8601 (AAAA-MM-DDTHH:MM:SS)", "Crítica", "Cuarentena", "Validez de formato"),
    ("R04", "ts", "Rango", "No es una fecha futura (ts ≤ hora de proceso)", "Crítica", "Cuarentena", "Validez de rangos"),
    ("R05", "ts", "Formato", "Minutos múltiplo de 15 (frecuencia de la estación)", "Advertencia", "Pasa a Silver y se registra", "Validez de formato"),
    ("R06", "estacion_id + ts", "Unicidad", "Una sola lectura por estación y ts (se conserva la primera)", "Crítica", "Cuarentena de la copia", "Unicidad"),
    ("R07", "lluvia_mm", "Completitud", "Valor obligatorio (no nulo ni vacío)", "Crítica", "Cuarentena", "Completitud"),
    ("R08", "lluvia_mm", "Formato", "Numérico con punto decimal (no '7,5')", "Crítica", "Cuarentena", "Validez de formato"),
    ("R09", "lluvia_mm", "Rango", "0 ≤ lluvia_mm ≤ 200 por intervalo de 15 min", "Crítica", "Cuarentena", "Validez de rangos"),
    ("R10", "nivel_m", "Rango", "0 ≤ nivel_m ≤ 15", "Advertencia", "Se anula el valor y se registra", "Validez de rangos"),
    ("R11", "temp_c", "Rango", "10 ≤ temp_c ≤ 45", "Advertencia", "Se anula el valor y se registra", "Validez de rangos"),
    ("R12", "nivel_m", "Variación", "Cambio ≤ 1 m entre lecturas consecutivas de 15 min", "Advertencia", "Pasa a Silver y se registra", "Validez de rangos"),
    # Geoespaciales
    ("G01", "geometry (F5)", "Geoespacial", "Geometría válida (sin auto-intersecciones)", "Crítica", "make_valid(); si falla, cuarentena", "Validez geoespacial"),
    ("G02", "crs (F4, F5)", "Geoespacial", "CRS = EPSG:32617", "Crítica", "Reproyectar a EPSG:32617", "(informativa)"),
    ("G03", "geometry (F4)", "Geoespacial", "La estación está dentro del área de la cuenca", "Crítica", "Registrar en cuarentena geoespacial", "Validez geoespacial"),
    ("G04", "geometry (F4)", "Geoespacial", "Coordenadas no nulas y distintas de (0,0)", "Crítica", "Anular geom y registrar en cuarentena", "Validez geoespacial"),
    ("G05", "geometry (F5)", "Geoespacial", "Sin solapamiento > 0,5 km² entre subcuencas", "Advertencia", "Se registra; pasa a Silver", "(informativa)"),
]
REGLAS_DF = pd.DataFrame(REGLAS, columns=["regla_id", "campo", "tipo", "criterio", "severidad", "accion", "dimension"])
SEVERIDAD = dict(zip(REGLAS_DF.regla_id, REGLAS_DF.severidad))

DIMENSIONES = {                        # dimensión -> reglas que la componen (sobre lecturas)
    "Completitud": ["R07"],
    "Unicidad": ["R06"],
    "Validez de rangos": ["R04", "R09", "R10", "R11", "R12"],
    "Validez de formato": ["R01", "R03", "R05", "R08"],
    "Integridad referencial": ["R02"],
}
UMBRALES = {                           # dimensión -> (valor mínimo en %, texto)
    "Completitud": (98.0, "≥ 98 %"),
    "Unicidad": (100.0, "100 %"),
    "Validez de rangos": (99.0, "≥ 99 %"),
    "Validez de formato": (99.0, "≥ 99 %"),
    "Integridad referencial": (100.0, "100 %"),
    "Validez geoespacial": (100.0, "100 %"),
}


def estado_semaforo(pct: float, minimo: float) -> str:
    """Verde si cumple el umbral; amarillo si queda hasta 2 puntos por debajo; rojo en otro caso."""
    if pct >= minimo:
        return "Verde"
    return "Amarillo" if pct >= minimo - 2 else "Rojo"


# ---------------------------------------------------------------------------
# Lecturas (F3) · Pandera
# ---------------------------------------------------------------------------
def preparar_tipos(df: pd.DataFrame) -> pd.DataFrame:
    """Convierte el texto crudo de Bronze a tipos de dato. Lo que no se pueda convertir queda vacío
    (NaN/NaT) y lo detectan las reglas. Conserva el texto original en columnas *_raw."""
    d = df[COLUMNAS_LECTURAS].copy().reset_index(drop=True)
    for c in COLUMNAS_LECTURAS:
        d[c] = d[c].astype("object").where(d[c].notna(), None)
    d["ts_raw"] = d["ts"]
    d["lluvia_raw"] = d["lluvia_mm"]
    d["ts"] = pd.to_datetime(d["ts"], errors="coerce", format=FORMATO_TS)
    for c in ["lluvia_mm", "nivel_m", "temp_c"]:
        d[c] = pd.to_numeric(d[c], errors="coerce").astype("float64")
    return d


def _variacion_ok(df: pd.DataFrame) -> pd.Series:
    d = df[["estacion_id", "ts", "nivel_m"]].sort_values(["estacion_id", "ts"])
    g = d.groupby("estacion_id")
    brusca = (g["nivel_m"].diff().abs() > 1.0) & (g["ts"].diff() <= pd.Timedelta(minutes=15))
    return ~brusca.reindex(df.index).fillna(False)


def construir_esquema(estaciones_validas, ahora) -> DataFrameSchema:
    """Esquema Pandera: cada Check lleva el id de la regla en su nombre (R01_..., R02_...)."""
    validas = set(estaciones_validas)
    vacio = lambda s: s.isna() | (s.astype("string").str.strip() == "")
    return DataFrameSchema(
        columns={
            "estacion_id": Column(nullable=True, checks=[
                Check(lambda s: s.astype("string").str.match(r"^EST-\d{3}$").fillna(False),
                      name="R01_formato_estacion", ignore_na=False),
                Check(lambda s: s.isin(validas), name="R02_estacion_en_catalogo"),
            ]),
            "ts": Column(nullable=True, checks=[
                Check(lambda s: s.notna(), name="R03_ts_iso8601", ignore_na=False),
                Check(lambda s: s <= ahora, name="R04_ts_no_futura"),
                Check(lambda s: (s.dt.minute % 15 == 0) & (s.dt.second == 0), name="R05_ts_multiplo_15min"),
            ]),
            "lluvia_mm": Column(nullable=True, checks=[Check(lambda s: s.between(0, 200), name="R09_lluvia_rango")]),
            "nivel_m": Column(nullable=True, checks=[Check(lambda s: s.between(0, 15), name="R10_nivel_rango")]),
            "temp_c": Column(nullable=True, checks=[Check(lambda s: s.between(10, 45), name="R11_temp_rango")]),
        },
        checks=[
            Check(lambda df: ~(df.duplicated(["estacion_id", "ts"]) & df["ts"].notna()), name="R06_unicidad"),
            Check(lambda df: ~vacio(df["lluvia_raw"]), name="R07_lluvia_obligatoria"),
            Check(lambda df: vacio(df["lluvia_raw"]) | df["lluvia_mm"].notna(), name="R08_lluvia_numerica"),
            Check(_variacion_ok, name="R12_variacion_nivel"),
        ],
        strict=False,
        coerce=False,
    )


def validar_lecturas(df_bronze: pd.DataFrame, estaciones_validas, ahora=None):
    """Valida un lote de lecturas (texto crudo de Bronze) en modo lazy.

    Devuelve un diccionario con: validos, rechazados (+ _regla, _motivo), fallas, por_regla, por_dimension, total.
    """
    ahora = pd.Timestamp(ahora) if ahora is not None else pd.Timestamp.now()
    d = preparar_tipos(df_bronze)
    esquema = construir_esquema(estaciones_validas, ahora)
    try:
        esquema.validate(d, lazy=True)
        fallas = pd.DataFrame(columns=["regla_id", "index"])
    except pa.errors.SchemaErrors as err:
        fc = err.failure_cases.dropna(subset=["index"]).copy()
        fc["regla_id"] = fc["check"].astype(str).str.split("_").str[0]
        fallas = fc[["regla_id", "index"]].drop_duplicates()
        fallas["index"] = fallas["index"].astype(int)
    fallas["severidad"] = fallas["regla_id"].map(SEVERIDAD)

    n = len(d)
    por_regla = (fallas.groupby("regla_id")["index"].nunique().reindex(
        [r for r in REGLAS_DF.regla_id if r.startswith("R")], fill_value=0).rename("fallas").reset_index())
    por_regla["evaluados"] = n

    por_dimension = []
    for dim, reglas in DIMENSIONES.items():
        afectados = fallas[fallas.regla_id.isin(reglas)]["index"].nunique()
        por_dimension.append({"dimension": dim, "reglas": ", ".join(reglas), "total": n,
                              "validos": n - afectados, "afectados": afectados})
    por_dimension = pd.DataFrame(por_dimension)

    criticas = fallas[fallas.severidad == "Crítica"]
    idx_rech = sorted(criticas["index"].unique())
    desc = REGLAS_DF.set_index("regla_id")["criterio"].to_dict()
    reglas_por_fila = criticas.groupby("index")["regla_id"].apply(lambda s: ",".join(sorted(s)))
    rechazados = df_bronze[COLUMNAS_LECTURAS].iloc[idx_rech].copy()
    rechazados["_regla"] = reglas_por_fila.reindex(idx_rech).values
    rechazados["_motivo"] = [" | ".join(desc[r] for r in rg.split(",")) for rg in rechazados["_regla"]]

    validos = d.drop(index=idx_rech)
    for regla, col in (("R10", "nivel_m"), ("R11", "temp_c")):      # advertencia: se anula el valor imposible
        idx = fallas[fallas.regla_id == regla]["index"].unique()
        validos.loc[validos.index.intersection(idx), col] = np.nan
    validos = validos[COLUMNAS_LECTURAS].reset_index(drop=True)

    return {"validos": validos, "rechazados": rechazados, "fallas": fallas,
            "por_regla": por_regla, "por_dimension": por_dimension, "total": n}


# ---------------------------------------------------------------------------
# Geoespacial (F4 y F5)
# ---------------------------------------------------------------------------
def _solo_poligonos(g):
    if g.geom_type in ("Polygon", "MultiPolygon"):
        return g
    return shapely.ops.unary_union([p for p in getattr(g, "geoms", []) if p.geom_type in ("Polygon", "MultiPolygon")])


def validar_geometrias(estaciones, subcuencas, crs_trabajo: int = CRS_TRABAJO, tolerancia_km2: float = 0.5):
    """Valida F4 (puntos) y F5 (polígonos). Devuelve capas corregidas, hallazgos y conteos."""
    hallazgos = []

    def anota(objeto, ident, regla, motivo, accion):
        hallazgos.append({"objeto": objeto, "id_objeto": str(ident), "regla": regla, "motivo": motivo, "accion": accion})

    crs_est, crs_sub = estaciones.crs, subcuencas.crs
    reproyectadas = {"estaciones": 0, "subcuencas": 0}
    est, sub = estaciones.copy(), subcuencas.copy()
    if est.crs is None or est.crs.to_epsg() != crs_trabajo:
        est = est.to_crs(epsg=crs_trabajo); reproyectadas["estaciones"] = len(est)
    if sub.crs is None or sub.crs.to_epsg() != crs_trabajo:
        sub = sub.to_crs(epsg=crs_trabajo); reproyectadas["subcuencas"] = len(sub)

    col_id = "id_subcuenca" if "id_subcuenca" in sub.columns else "id_subcuen"
    invalidas = sub[~sub.geometry.is_valid]
    for _, r in invalidas.iterrows():
        anota("subcuencas", r[col_id], "G01", "Geometría inválida (auto-intersección)", "make_valid() aplicado")
    sub["geometry"] = sub.geometry.make_valid().apply(_solo_poligonos)
    corregidas = int(invalidas.shape[0] - (~sub.geometry.is_valid).sum())
    for _, r in sub[~sub.geometry.is_valid].iterrows():
        anota("subcuencas", r[col_id], "G01", "Geometría inválida no corregible", "Cuarentena")

    nula = est.geometry.isna() | est.geometry.is_empty
    cero = (~nula) & (est.geometry.x == 0) & (est.geometry.y == 0)
    for _, r in est[nula | cero].iterrows():
        anota("estaciones", r["estacion_id"], "G04", "Coordenadas nulas o en (0,0)", "geom anulada en Silver")

    cuenca = sub.geometry.union_all() if hasattr(sub.geometry, "union_all") else sub.geometry.unary_union
    evaluables = est[~(nula | cero)]
    fuera = evaluables[~evaluables.within(cuenca)]
    for _, r in fuera.iterrows():
        anota("estaciones", r["estacion_id"], "G03", "Estación fuera del área de la cuenca",
              "Se conserva en Silver; la unión espacial la deja fuera de Gold")

    solapes, filas = [], list(sub.itertuples())
    for i in range(len(filas)):
        for j in range(i + 1, len(filas)):
            area = filas[i].geometry.intersection(filas[j].geometry).area / 1e6
            if area > tolerancia_km2:
                solapes.append((getattr(filas[i], col_id), getattr(filas[j], col_id), round(area, 2)))
    for a, b, area in solapes:
        anota("subcuencas", f"{a}~{b}", "G05", f"Solapamiento de {area} km²", "Se registra; pasa a Silver")

    h = pd.DataFrame(hallazgos, columns=["objeto", "id_objeto", "regla", "motivo", "accion"])
    n_obj = len(est) + len(sub)
    criticas = h[h.regla.isin(["G01", "G03", "G04"])]
    afectados = criticas[["objeto", "id_objeto"]].drop_duplicates().shape[0]
    resumen = pd.DataFrame([
        {"regla_id": "G01", "fallas": int(len(invalidas)), "evaluados": len(sub)},
        {"regla_id": "G02", "fallas": int(sum(reproyectadas.values())), "evaluados": n_obj},
        {"regla_id": "G03", "fallas": int(len(fuera)), "evaluados": len(evaluables)},
        {"regla_id": "G04", "fallas": int((nula | cero).sum()), "evaluados": len(est)},
        {"regla_id": "G05", "fallas": len(solapes), "evaluados": len(sub) * (len(sub) - 1) // 2},
    ])
    return {"estaciones": est, "subcuencas": sub, "hallazgos": h, "resumen": resumen,
            "dimension": {"total": n_obj, "validos": n_obj - afectados, "afectados": afectados},
            "reproyectadas": reproyectadas, "corregidas": corregidas, "solapes": solapes,
            "crs_origen": {"F4": str(crs_est), "F5": str(crs_sub)}}


def reporte_dimensiones(por_dimension: pd.DataFrame, geo_dimension: dict, retraso_horas: float | None):
    """Arma la tabla del reporte de calidad (7 dimensiones del cuaderno) con su estado semáforo."""
    filas = []
    for _, r in por_dimension.iterrows():
        pct = round(100.0 * r["validos"] / r["total"], 2) if r["total"] else 100.0
        minimo, txt = UMBRALES[r["dimension"]]
        filas.append({"dimension": r["dimension"], "reglas": r["reglas"], "total": int(r["total"]), "validos": int(r["validos"]),
                      "pct": pct, "umbral": txt, "estado": estado_semaforo(pct, minimo)})
    if retraso_horas is not None:
        estado = "Verde" if retraso_horas < 2 else ("Amarillo" if retraso_horas < 4 else "Rojo")
        filas.append({"dimension": "Oportunidad (frescura)", "reglas": "Retraso = hora de proceso − último ts válido (h)",
                      "total": 1, "validos": int(retraso_horas < 2), "pct": round(retraso_horas, 1), "umbral": "< 2 h", "estado": estado})
    g = geo_dimension
    pct = round(100.0 * g["validos"] / g["total"], 2)
    filas.append({"dimension": "Validez geoespacial", "reglas": "G01, G03, G04", "total": g["total"], "validos": g["validos"],
                  "pct": pct, "umbral": "100 %", "estado": estado_semaforo(pct, 100.0)})
    orden = ["Completitud", "Unicidad", "Validez de rangos", "Validez de formato", "Integridad referencial",
             "Oportunidad (frescura)", "Validez geoespacial"]
    df = pd.DataFrame(filas)
    df["o"] = df["dimension"].map({k: i for i, k in enumerate(orden)})
    return df.sort_values("o").drop(columns="o").reset_index(drop=True)
