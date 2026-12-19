-- =====================================================================
-- HidroDatos · Script 05 (equipo): objetos adicionales para los Laboratorios 1, 2 y 3
-- No modifica los scripts 01-04 del curso. Es idempotente (se puede ejecutar varias veces).
-- =====================================================================

-- Lab 2 · lecturas validadas que esperan su carga a Silver (las escribe validar_calidad)
CREATE TABLE IF NOT EXISTS silver.stg_lecturas_validas (
    run_id       TEXT NOT NULL,
    estacion_id  TEXT NOT NULL,
    ts           TIMESTAMP NOT NULL,
    lluvia_mm    NUMERIC(6,1),
    nivel_m      NUMERIC(6,2),
    temp_c       NUMERIC(4,1)
);
CREATE INDEX IF NOT EXISTS ix_stg_lecturas_run ON silver.stg_lecturas_validas (run_id);

-- Lab 2 · cuarentena: una lectura rechazada por la misma regla se registra una sola vez
CREATE UNIQUE INDEX IF NOT EXISTS ux_cuarentena_lecturas
    ON quarantine.lecturas_rechazadas (md5(registro_original::text), regla);

-- Lab 2 · cuarentena de objetos geoespaciales
CREATE TABLE IF NOT EXISTS quarantine.geometrias_rechazadas (
    id             BIGSERIAL PRIMARY KEY,
    objeto         TEXT NOT NULL,          -- estaciones | subcuencas
    id_objeto      TEXT NOT NULL,
    regla          TEXT NOT NULL,
    motivo         TEXT,
    accion         TEXT,
    _id_ejecucion  TEXT,
    fecha          TIMESTAMP DEFAULT now(),
    reprocesado    BOOLEAN DEFAULT FALSE,
    UNIQUE (objeto, id_objeto, regla)
);

-- Lab 2 · resultado de cada regla y dimensión por ejecución
CREATE TABLE IF NOT EXISTS etl_control.calidad_resultado (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL,
    nivel       TEXT NOT NULL,             -- regla | dimension
    regla_id    TEXT NOT NULL,
    dimension   TEXT,
    severidad   TEXT,
    evaluados   INTEGER,
    fallas      INTEGER,
    fecha       TIMESTAMP DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_calidad_run ON etl_control.calidad_resultado (run_id);

-- Lab 2 · reporte de calidad del lote
CREATE TABLE IF NOT EXISTS etl_control.reporte_calidad (
    run_id     TEXT NOT NULL,
    dimension  TEXT NOT NULL,
    reglas     TEXT,
    total      INTEGER,
    validos    INTEGER,
    pct        NUMERIC(6,2),
    umbral     TEXT,
    estado     TEXT,
    decision   TEXT,
    fecha      TIMESTAMP DEFAULT now(),
    PRIMARY KEY (run_id, dimension)
);

-- Lab 3 · alertas emitidas por el pipeline
CREATE TABLE IF NOT EXISTS etl_control.alerta (
    id         BIGSERIAL PRIMARY KEY,
    fecha      TIMESTAMP DEFAULT now(),
    run_id     TEXT,
    task_id    TEXT,
    severidad  TEXT,
    metrica    TEXT,
    mensaje    TEXT,
    canal      TEXT
);

-- Lab 3 · métricas de observabilidad (una fila por métrica y ejecución)
CREATE TABLE IF NOT EXISTS etl_control.metrica (
    id         BIGSERIAL PRIMARY KEY,
    fecha      TIMESTAMP DEFAULT now(),
    run_id     TEXT,
    metrica    TEXT,
    valor      NUMERIC,
    umbral     TEXT,
    estado     TEXT                         -- ok | advertencia | critica
);

-- Lab 3 · linaje operativo (entradas y salidas de cada tarea)
CREATE TABLE IF NOT EXISTS etl_control.linaje (
    id         BIGSERIAL PRIMARY KEY,
    run_id     TEXT,
    task_id    TEXT,
    entrada    TEXT,
    salida     TEXT,
    fecha      TIMESTAMP DEFAULT now()
);
