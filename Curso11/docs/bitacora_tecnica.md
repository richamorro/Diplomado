# Bitácora técnica · Curso 11

> Las fechas y responsables son provisionales: ajústelas a las sesiones reales del equipo ✏️.

| Fecha ✏️ | Actividad | Decisión técnica | Problema y solución | Responsable ✏️ |
|---|---|---|---|---|
| Sesión 1 | Perfilado de fuentes | Usar PostgreSQL 16 + PostGIS; capas Bronze/Silver/Gold | F1 con 10 grafías de `estado`, 1 238 cerradas sin `fecha_cierre`, 52 con cierre < apertura → reglas de limpieza en Silver | ✏️ |
| Sesión 1 | Lab 1 | Carga incremental con marca de agua (`updated_at`, `ts`); UPSERT | Reejecutar sin cambios actualizaba 61 918 filas sin duplicar → idempotencia verificada | ✏️ |
| Sesión 1 | Lab 1 | Columnas técnicas `_fuente`, `_fecha_ingesta`, `_id_ejecucion`, `_hash_registro` | — | ✏️ |
| Sesión 2 | Lab 2 | Validación con Pandera (reglas R01–R12 lecturas, G01–G05 geo) y cuarentena | 760 de 53 962 lecturas rechazadas (1,41 %); SC-07 inválida reparada con `make_valid` | ✏️ |
| Sesión 2 | Lab 2 | Contrato de datos YAML para F3 | — | ✏️ |
| Sesión 3 | Lab 3 | DAG de 8 tareas con reintentos exponenciales y callback de falla | `airflow dags test` con API caída esperaba 5 min por reintento → espera configurable (`HIDRO_RETRY_DELAY_SEG`) | ✏️ |
| Sesión 3 | Lab 3 | Lote retenido si rechazo > 5 % y ≥ 100 filas | 12 lecturas futuras (100 % de un lote pequeño) bloqueaban la carga → mínimo de 100 filas | ✏️ |
| Sesión 3 | Lab 3 | SLA de frescura 6,25 h | Con 5 h el SLA siempre salía en rojo porque la corrida de las 05:00 procesa datos de las 23:45 | ✏️ |
| Pendiente ✏️ | Proyecto final | — | — | ✏️ |
