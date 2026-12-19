# Diplomado · Curso 11 · Procesos ETL/ELT Avanzados y Calidad de Datos

Entrega del **Cuaderno de Trabajo del Curso 11** (Academia de Talento · Canal de Panamá · USMA), desarrollado sobre el caso integrador **HidroDatos**.

## Contenido del repositorio

| Carpeta / archivo | Qué contiene |
|---|---|
| `Recursos-Cuaderno de trabajo/` | Recursos entregados por el curso: datasets (F1–F5), scripts de la base de datos, plantillas y código base |
| `Curso11/notebooks/` | Notebooks de Jupyter con todas las actividades y laboratorios, ya ejecutados |
| `Curso11/src/` | Código del pipeline (`etl_hidrodatos.py`), reglas de calidad (`validaciones_calidad.py`) y utilidades |
| `Curso11/dags/` | DAG de Apache Airflow `hidrodatos_diario` |
| `Curso11/sql/` | Objetos adicionales de base de datos (auditoría, alertas, métricas, linaje, cuarentena) |
| `Curso11/docs/` | Contrato de datos (YAML), runbook, bitácora técnica, diagramas y reportes de calidad |
| `Curso11/tools/` | Generadores de los notebooks (opcional) |
| `Cuaderno_de_Trabajo_Curso_11_completado.pdf` | El cuaderno original con los campos completados |

## Notebooks y actividades

| Notebook | Actividades del cuaderno | Peso |
|---|---|---|
| `01_sesion1_diagnostico_etl_elt.ipynb` | Act. 1.1 Evaluación diagnóstica · Act. 1.2 ¿ETL o ELT? · Act. 1.3 Perfilado de fuentes | Formativa |
| `02_lab1_pipeline_multifuente.ipynb` | Laboratorio No. 1 · Pipeline ETL/ELT multifuente, idempotencia y manejo de errores | 20 % |
| `03_sesion2_actividades_calidad.ipynb` | Act. 2.1 Caza de errores · Act. 2.2 Contrato de datos de F3 | Formativa |
| `04_lab2_validacion_calidad.ipynb` | Laboratorio No. 2 · Validación, cuarentena, validación geoespacial y reporte de calidad | 20 % |
| `05_sesion3_lab3_orquestacion.ipynb` | Act. 3.1 DAG en papel · Laboratorio No. 3 · Orquestación, auditoría, linaje, métricas, alertas y simulación de fallas | 20 % |
| `06_proyecto_final_plantilla.ipynb` | Proyecto Final · Flujo de integración del Proyecto Aplicado Integrador | 30 % |

## Arquitectura

```
F1 PostgreSQL (órdenes)  ─┐
F2 CSV (activos)          ├─► BRONZE (dato crudo + columnas técnicas)
F3 API REST (lecturas)    │        │  validar_calidad (Pandera + reglas geo) ──► quarantine.*
F4 GeoPackage (estaciones)│        ▼
F5 Shapefile (subcuencas) ┘    SILVER (tipos, homologación, UPSERT, EPSG:32617)
                                   ▼
                               GOLD  gold.disponibilidad_activos_diaria
                                     gold.lluvia_subcuenca_diaria
```

Orquestado por el DAG `hidrodatos_diario` (05:00 diario, 3 reintentos con espera exponencial y alerta al fallar). Cada tarea queda registrada en `etl_control.auditoria_ejecucion` y `etl_control.linaje`.

## Cómo ejecutarlo

1. **Base de datos:** PostgreSQL 16 con PostGIS. Ejecute los scripts de `Recursos-Cuaderno de trabajo/02 Base de datos` y luego `Curso11/sql/05_objetos_adicionales.sql`.
2. **Entorno de Python:**
   ```bash
   python -m venv .venv
   .venv\Scripts\activate        # Windows  (Linux/Mac: source .venv/bin/activate)
   pip install -r Curso11/requirements.txt
   ```
3. **Credenciales:** copie `Curso11/.env.ejemplo` a `Curso11/.env` y escriba su cadena de conexión. El `.env` está en `.gitignore` y **no se sube** al repositorio.
4. **API simulada (F3):** ejecútela desde su propia carpeta: `cd "Recursos-Cuaderno de trabajo/01 Datasets/F3_api_lecturas"` y `python api_lecturas_mock.py`. (Los notebooks también la inician solos.)
5. **Notebooks:** ábralos en orden (01 → 06) con el kernel del entorno virtual.
6. **Airflow (opcional):** instálelo en un entorno aparte (en Windows, con WSL2 o Docker), apunte `dags_folder` a `Curso11/dags/` y ejecute `airflow dags test hidrodatos_diario 2026-11-10`.

## Resultados principales

- Carga inicial: 61 918 órdenes, 1 500 activos, 53 202 lecturas válidas, 40 estaciones y 12 subcuencas en Silver; 34 231 filas de disponibilidad y 168 de lluvia por subcuenca en Gold.
- 760 lecturas rechazadas (1,41 %) enviadas a cuarentena con su regla y motivo; decisión del lote: **publicar con advertencia**.
- Idempotencia verificada: repetir la carga no duplica (61 918 → 61 918) y la carga incremental lee solo 35 cambios.
- Cuatro fallas simuladas (API caída, cambio de esquema del CSV, 30 % de lecturas negativas y SLA de frescura) detectadas, alertadas y recuperadas.

Los resultados guardados en los notebooks se obtuvieron con PostgreSQL 16, PostGIS 3.4 y Apache Airflow 2.10.5.
