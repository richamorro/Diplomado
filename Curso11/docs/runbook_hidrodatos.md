# Runbook · Pipeline HidroDatos (`hidrodatos_diario`)

> Campos marcados con ✏️ los completa el equipo (nombres, correos, canales reales).

## 1. Propósito y usuarios
Carga cada día a las 05:00 las órdenes de trabajo (F1), el catálogo de activos (F2), las lecturas de la API (F3) y los datos geoespaciales (F4, F5). Publica `gold.disponibilidad_activos_diaria` y `gold.lluvia_subcuenca_diaria` para la dirección y operaciones.
**SLA de frescura:** la lectura más reciente (23:45) debe estar en Silver antes de las 06:00 (retraso ≤ 6,25 h).

## 2. Dónde mirar primero
| Qué | Dónde |
|---|---|
| Estado de tareas | Interfaz de Airflow → DAG `hidrodatos_diario` → Grid |
| Auditoría por tarea | `SELECT * FROM etl_control.auditoria_ejecucion ORDER BY id DESC;` |
| Alertas | `SELECT * FROM etl_control.alerta ORDER BY id DESC;` |
| Métricas | `SELECT * FROM etl_control.metrica WHERE run_id = '<run_id>';` |
| Registros rechazados | `quarantine.lecturas_rechazadas`, `quarantine.geometrias_rechazadas` |
| Reporte de calidad | `etl_control.reporte_calidad` y `docs/reportes/*.csv` |

## 3. Fallas frecuentes
| Síntoma | Causa probable | Qué hacer | Quién |
|---|---|---|---|
| `extraer_api` falla tras 3 reintentos (HTTP 500 / sin respuesta) | La API de F3 está caída | Confirmar con el dueño de la API ✏️; cuando vuelva, relanzar la tarea desde Airflow (*Clear*). La marca de agua no avanzó: no se pierden datos | Responsable del pipeline ✏️ |
| `extraer_activos` falla con `ErrorEsquema` | El CSV de F2 cambió de columnas | No tocar Silver (queda intacto). Pedir al productor el esquema acordado o actualizar el contrato y el mapeo | Responsable ✏️ + dueño de F2 ✏️ |
| `validar_calidad` falla con `LoteRetenido` | > 5 % de lecturas rechazadas | Revisar `quarantine.lecturas_rechazadas` agrupado por `_regla`; avisar al productor; no forzar la carga | Responsable ✏️ + dueño de F3 ✏️ |
| Alerta de frescura | Pipeline terminó tarde o no hay datos nuevos | Revisar duración de tareas y si F3 entregó el último intervalo | Responsable ✏️ |
| Gold vacío o sin la fecha esperada | `cargar_silver` o `construir_gold` no corrieron | Mirar la auditoría y relanzar desde la tarea fallida | Responsable ✏️ |

## 4. Reproceso de fechas
```
airflow dags trigger hidrodatos_diario --conf '{"desde": "2026-10-01", "hasta": "2026-10-31"}'
```
Gold se reconstruye borrando e insertando solo ese rango, y Silver usa UPSERT: repetir el reproceso no duplica datos.
Registros en cuarentena: corregirlos, revalidarlos y cargarlos con el UPSERT (ver notebook 04); marcar `reprocesado = true`.

## 5. Escalamiento y contactos ✏️
| Nivel | Cuándo | Contacto |
|---|---|---|
| 1 | Primera alerta | ✏️ |
| 2 | Sin solución en 1 h hábil o dato publicado incorrecto | ✏️ |
| Productores de datos | F1 ✏️ · F2 ✏️ · F3 ✏️ · F4/F5 ✏️ | |
