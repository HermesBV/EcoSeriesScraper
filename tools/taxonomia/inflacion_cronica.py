"""Reglas de «Inflaciones Crónicas» (brotes, IIEP) y de la inflación anual de «Programas de Estabilización».

Alcance: las fuentes completas ``iiep-inflacion-cronica`` y ``bm-inflacion`` (por ``Variable``).

Árbol (Tema «Precios»):

    Brotes de inflación alta > Total | Crónicos | No crónicos
    IPC > Argentina | Bolivia | Brasil | … | Venezuela    los 13 países de la Tabla 1

La inflación anual de cada país es el IPC nivel general: va con el IPC, con el país como cobertura, como el de
Estados Unidos («IPC · Nivel general · Estados Unidos»). Argentina también: la serie del Banco Mundial no va en
Nacional junto al IPC del INDEC, para que en el buscador no se confunda con él.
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
    return Clasificacion(tema="Precios", indicador="IPC", cobertura=pais,
                         nombre=con_medida(f"IPC{SEPARADOR}Nivel general{SEPARADOR}{pais}", PROMEDIO_ANUAL),
                         unidad="%")


_POR_FUENTE = {"iiep-inflacion-cronica": _brotes, "bm-inflacion": _inflacion}


def clasificar(serie: Serie) -> Clasificacion | None:
    regla = _POR_FUENTE.get(serie.fuente)
    return regla(serie) if regla else None
