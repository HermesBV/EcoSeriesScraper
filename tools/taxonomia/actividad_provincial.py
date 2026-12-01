"""Reglas de la actividad provincial del IIEP (``iiep-actividad-provincial``).

    Actividad
    └── Actividad provincial          (indicador; las 26 series cuelgan directo de él)

Cada serie es una jurisdicción (24 provincias, con Buenos Aires partida en Partidos del GBA y Resto
de Buenos Aires) más el agregado nacional del mismo cálculo. Son una sola serie por jurisdicción,
así que la jurisdicción no se abre como nivel (regla 4 de ``docs/taxonomia.md``: sin niveles de un
solo hijo) y va en el nombre: «Actividad provincial · Córdoba». El agregado nacional no es el EMAE
(excluye la administración pública y pondera por valor agregado de 2004): conserva su rótulo,
«Nacional (agregado)», y no se omite como cobertura natural.

El índice ya está desestacionalizado por construcción (lo dice la descripción): la medida no va en
el nombre porque no hay otra versión con la que distinguirlo.
"""

from __future__ import annotations

from . import Clasificacion, Serie
from .texto import unir

FUENTE = "iiep-actividad-provincial"
TEMA = "Actividad"
INDICADOR = "Actividad provincial"
UNIDAD = "Índice (EMAE 2004=100, ponderado por empleo provincial)"


def clasificar(serie: Serie) -> Clasificacion | None:
    if serie.fuente != FUENTE or not serie.variable.startswith("actividad_provincial_") or not serie.columna:
        return None
    return Clasificacion(tema=TEMA, indicador=INDICADOR, nombre=unir(INDICADOR, serie.columna), unidad=UNIDAD)
