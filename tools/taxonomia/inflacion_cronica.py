"""Reglas de «Inflaciones crónicas y programas de estabilización» (IIEP) y de su inflación de fondo.

Alcance: las fuentes completas ``iiep-inflacion-cronica`` y ``bm-inflacion`` (por ``Variable``).

Árbol (Tema «Precios»):

    Brotes de inflación alta > Total | Crónicos | No crónicos
    IPC > Nacional > Nivel general                     Argentina (var. % del promedio anual)
    IPC > Bolivia | Brasil | … | Venezuela             los otros 12 países de la Tabla 1

La inflación anual de cada país es el IPC nivel general: va con el IPC, como el de Estados Unidos
(«IPC · Nivel general · Estados Unidos»), y la de Argentina junto al IPC nacional del INDEC, con el
mismo nombre que la variación interanual salvo la medida. La fuente (Banco Mundial) es un atributo.
"""

from __future__ import annotations

from . import Clasificacion, Serie
from .texto import SEPARADOR, con_medida

BROTES = "Brotes de inflación alta"
_BROTES = {
    "brotes-inflacion-alta": ("Total", BROTES),
    "brotes-inflacion-alta-cronicos": ("Crónicos", f"{BROTES}{SEPARADOR}Crónicos"),
    "brotes-inflacion-alta-no-cronicos": ("No crónicos", f"{BROTES}{SEPARADOR}No crónicos"),
}
PROMEDIO_ANUAL = "var. % del promedio anual"
_PREFIJO_IPC = "inflacion_ipc_"


def _brotes(serie: Serie) -> Clasificacion | None:
    regla = _BROTES.get(serie.variable)
    if regla is None:
        return None
    cobertura, nombre = regla
    return Clasificacion(tema="Precios", indicador=BROTES, cobertura=cobertura, nombre=nombre,
                         unidad="Cantidad de brotes")


def _inflacion(serie: Serie) -> Clasificacion | None:
    if not serie.variable.startswith(_PREFIJO_IPC) or not serie.columna:
        return None
    pais = serie.columna
    if serie.variable == f"{_PREFIJO_IPC}arg":
        return Clasificacion(tema="Precios", indicador="IPC", cobertura="Nacional", apertura="Nivel general",
                             nombre=con_medida(f"IPC{SEPARADOR}Nivel general", PROMEDIO_ANUAL), unidad="%")
    return Clasificacion(tema="Precios", indicador="IPC", cobertura=pais,
                         nombre=con_medida(f"IPC{SEPARADOR}Nivel general{SEPARADOR}{pais}", PROMEDIO_ANUAL),
                         unidad="%")


_POR_FUENTE = {"iiep-inflacion-cronica": _brotes, "bm-inflacion": _inflacion}


def clasificar(serie: Serie) -> Clasificacion | None:
    regla = _POR_FUENTE.get(serie.fuente)
    return regla(serie) if regla else None
