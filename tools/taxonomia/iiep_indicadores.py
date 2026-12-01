"""Reglas de los indicadores del IIEP del documento «Dollars Left Untouched» (AAEP 2026).

Alcance: las fuentes completas ``iiep-restriccion`` y ``iiep-incertidumbre`` (por ``Variable``).

Árbol:

    Sector externo > Restricción a la compra de dólares   Índice | Componentes > Puntaje de acceso, Recargo impositivo
    Mercados financieros > Incertidumbre multidimensional Índice | Versión reducida | Versión Google Trends |
                                                          Contribuciones > una por variable

La incertidumbre va en «Mercados financieros», junto al riesgo país y el VIX, porque la mayor parte de
su varianza es volatilidad cambiaria, de tasas y bursátil; no hay un tema propio de expectativas.
"""

from __future__ import annotations

from . import Clasificacion, Serie

RESTRICCION = "Restricción a la compra de dólares"
INCERTIDUMBRE = "Incertidumbre multidimensional"
_ATESORAMIENTO = "Atesoramiento de personas humanas"

_RESTRICCION = {
    "restriccion_r": ("Índice de restricción a la compra de dólares para atesoramiento", "Índice", ""),
    "restriccion_a": ("Puntaje de acceso a la compra de dólares para atesoramiento", "Componentes", "Puntaje de acceso"),
    "restriccion_t": ("Recargo impositivo sobre la compra de dólares para atesoramiento", "Componentes",
                      "Recargo impositivo"),
}


def _restriccion(serie: Serie) -> Clasificacion | None:
    regla = _RESTRICCION.get(serie.variable)
    if regla is None:
        return None
    nombre, apertura, medida = regla
    return Clasificacion(tema="Sector externo", indicador=RESTRICCION, nombre=nombre, cobertura=_ATESORAMIENTO,
                         apertura=apertura, medida=medida)


def _incertidumbre(serie: Serie) -> Clasificacion | None:
    if serie.variable == "incertidumbre-z":
        return Clasificacion(tema="Mercados financieros", indicador=INCERTIDUMBRE, cobertura="Índice",
                             nombre="Índice de incertidumbre multidimensional")
    if serie.variable == "incertidumbre-reducido-z":
        return Clasificacion(tema="Mercados financieros", indicador=INCERTIDUMBRE, cobertura="Versión reducida",
                             nombre="Índice de incertidumbre multidimensional, versión reducida")
    if serie.variable == "incertidumbre-gt-z":
        return Clasificacion(tema="Mercados financieros", indicador=INCERTIDUMBRE, cobertura="Versión Google Trends",
                             nombre="Índice de incertidumbre multidimensional, versión Google Trends")
    prefijo = "incertidumbre-contribucion-"
    if serie.variable.startswith(prefijo) and serie.columna.startswith("Contribución: "):
        variable = serie.columna.removeprefix("Contribución: ")
        return Clasificacion(tema="Mercados financieros", indicador=INCERTIDUMBRE, cobertura="Contribuciones",
                             apertura=variable, nombre=f"Contribución al índice de incertidumbre: {variable}")
    return None


_POR_FUENTE = {"iiep-restriccion": _restriccion, "iiep-incertidumbre": _incertidumbre}


def clasificar(serie: Serie) -> Clasificacion | None:
    regla = _POR_FUENTE.get(serie.fuente)
    return regla(serie) if regla else None
