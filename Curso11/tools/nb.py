"""Ayudas para generar y ejecutar los notebooks (tools/generar_*.py los usan)."""
import nbformat as nbf
from nbclient import NotebookClient
from pathlib import Path

NB_DIR = Path(__file__).resolve().parents[1] / "notebooks"
SETUP = '''import sys, os, warnings
sys.path.insert(0, "../src")
warnings.filterwarnings("ignore")
import logging; logging.getLogger("hidrodatos").setLevel(logging.ERROR)
import pandas as pd
pd.set_option("display.width", 200); pd.set_option("display.max_columns", 30); pd.set_option("display.max_colwidth", 80)
import etl_hidrodatos as etl
import validaciones_calidad as vc
import utilidades_notebook as u
from IPython.display import display, Image, Markdown
print("Base de datos:", etl.engine.url.render_as_string(hide_password=True))'''


def construir(celdas, nombre):
    nb = nbf.v4.new_notebook()
    nb.cells = [nbf.v4.new_markdown_cell(c) if t == "md" else nbf.v4.new_code_cell(c) for t, c in celdas]
    nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
    NB_DIR.mkdir(exist_ok=True)
    ruta = NB_DIR / nombre
    NotebookClient(nb, timeout=900, kernel_name="python3", resources={"metadata": {"path": str(NB_DIR)}}).execute()
    nbf.write(nb, ruta)
    errores = [o for c in nb.cells if c.cell_type == "code" for o in c.get("outputs", []) if o.get("output_type") == "error"]
    print(nombre, "celdas:", len(nb.cells), "errores:", len(errores))
    return ruta
