"""Diagramas del cuaderno (flujo por capas, DAG y linaje) dibujados con matplotlib."""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

COLORES = {"fuentes": "#0F3D6B", "bronze": "#A0522D", "silver": "#6B7B8C", "gold": "#A8800C", "consumo": "#7030A0", "tarea": "#7030A0"}
DIAGRAMAS = Path(__file__).resolve().parents[1] / "docs" / "diagramas"


def _caja(ax, x, y, w, h, titulo, lineas, color):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12", fc="white", ec=color, lw=2))
    ax.add_patch(FancyBboxPatch((x, y + h - 0.7), w, 0.7, boxstyle="round,pad=0.02,rounding_size=0.12", fc=color, ec=color))
    ax.text(x + w / 2, y + h - 0.35, titulo, ha="center", va="center", color="white", fontsize=12, fontweight="bold")
    for i, t in enumerate(lineas):
        ax.text(x + 0.12, y + h - 1.05 - i * 0.5, t, ha="left", va="center", fontsize=8.2, color="#222")


def flujo_capas(nombre, columnas, titulo=None):
    """columnas: lista de (titulo, clave_color, [líneas]) → diagrama fuentes → bronze → silver → gold."""
    n = len(columnas)
    fig, ax = plt.subplots(figsize=(3.6 * n, 5.6))
    ax.set_xlim(0, 3.6 * n); ax.set_ylim(0, 5.6); ax.axis("off")
    for i, (t, k, lineas) in enumerate(columnas):
        _caja(ax, 0.1 + 3.6 * i, 0.2, 3.1, 5.0, t, lineas, COLORES[k])
        if i < n - 1:
            ax.annotate("", xy=(3.6 * (i + 1) + 0.08, 2.7), xytext=(3.6 * i + 3.22, 2.7), arrowprops=dict(arrowstyle="-|>", color="#7030A0", lw=2))
    if titulo:
        ax.set_title(titulo, fontsize=13, fontweight="bold", color="#0F3D6B")
    DIAGRAMAS.mkdir(parents=True, exist_ok=True)
    ruta = DIAGRAMAS / f"{nombre}.png"
    fig.savefig(ruta, dpi=140, bbox_inches="tight"); plt.close(fig)
    return ruta


def dag(nombre, nodos, aristas, titulo=None):
    """nodos: {id: (columna, fila, color)}; aristas: [(origen, destino)]."""
    fig, ax = plt.subplots(figsize=(15, 4.2))
    w, h = 1.35, 0.62
    pos = {k: (c * 1.12, 2.6 - f * 0.95) for k, (c, f, _) in nodos.items()}
    ax.set_xlim(-0.2, max(x for x, _ in pos.values()) + w + 0.2); ax.set_ylim(-0.4, 3.4); ax.axis("off")
    for a, b in aristas:
        (x1, y1), (x2, y2) = pos[a], pos[b]
        ax.annotate("", xy=(x2 - 0.02, y2 + h / 2), xytext=(x1 + w + 0.02, y1 + h / 2),
                    arrowprops=dict(arrowstyle="-|>", color="#555", lw=1.4, shrinkA=0, shrinkB=0))
    for k, (c, f, col) in nodos.items():
        x, y = pos[k]
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=COLORES.get(col, col), ec="white"))
        ax.text(x + w / 2, y + h / 2, k, ha="center", va="center", color="white", fontsize=9, fontweight="bold")
    if titulo:
        ax.set_title(titulo, fontsize=13, fontweight="bold", color="#0F3D6B")
    DIAGRAMAS.mkdir(parents=True, exist_ok=True)
    ruta = DIAGRAMAS / f"{nombre}.png"
    fig.savefig(ruta, dpi=140, bbox_inches="tight"); plt.close(fig)
    return ruta
