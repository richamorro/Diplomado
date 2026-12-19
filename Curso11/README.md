# Curso 11 · Procesos ETL/ELT avanzados y calidad de datos (caso HidroDatos)

Pipeline completo Bronze → Silver → Gold con PostgreSQL/PostGIS, validación de calidad con Pandera, cuarentena, auditoría, linaje, métricas y orquestación con Apache Airflow.

## Estructura
| Carpeta | Contenido |
|---|---|
| `notebooks/` | 01 Sesión 1 (Act. 1.1–1.3) · 02 Lab 1 · 03 Sesión 2 (Act. 2.1–2.2) · 04 Lab 2 · 05 Sesión 3 + Lab 3 · 06 plantilla Proyecto Final |
| `src/` | `etl_hidrodatos.py` (pipeline), `validaciones_calidad.py`, utilidades |
| `dags/` | `hidrodatos_diario.py` (DAG de Airflow) |
| `sql/` | `05_objetos_adicionales.sql` (además de los scripts de `Recursos-Cuaderno de trabajo/02 Base de datos`) |
| `docs/` | contrato de datos, runbook, bitácora, diagramas, reportes de calidad |
| `tools/` | generadores de los notebooks (opcional) |

## Cómo ejecutar
1. Crear la base de datos con los scripts SQL de `Recursos-Cuaderno de trabajo/02 Base de datos` (PostgreSQL 16 + PostGIS) y luego `sql/05_objetos_adicionales.sql`.
2. `python -m venv .venv`, activar, `pip install -r Curso11/requirements.txt`.
3. Copiar `.env.ejemplo` a `.env` y poner su cadena de conexión. **El `.env` nunca se sube a Git.**
4. Arrancar la API simulada **desde su propia carpeta** (`F3_api_lecturas`): `python api_lecturas_mock.py`. El script del recurso trae una ruta de Windows fija; si falla, corrija la línea `AQUI`.
5. Abrir los notebooks en orden (Kernel de Python del venv).
6. Airflow (opcional, se instala aparte; en Windows use WSL2 o Docker): copiar o enlazar `dags/hidrodatos_diario.py` a su carpeta de DAGs y ejecutar `airflow dags test hidrodatos_diario 2026-11-10`.

Los resultados guardados en los notebooks se obtuvieron con PostgreSQL 16, PostGIS 3.4 y Airflow 2.10.5. Los campos ✏️ son datos personales o del equipo y deben completarse.
