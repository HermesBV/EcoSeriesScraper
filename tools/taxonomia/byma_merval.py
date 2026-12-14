"""Reglas del Merval diario de BYMA Data (``byma-merval``).

    Mercados financieros > Índices bursátiles > Generales
        Índice bursátil · Merval                (cierre, apertura, máximo, mínimo, var. % diaria)
        Índice bursátil · Merval, publicado sin empalmar

Mismo indicador, cobertura y nombre que el Merval de datos.gob.ar (IAMC, hasta 2024): miden lo mismo.
La medida (apertura, máximo…) va entre paréntesis; el cierre es la serie sin medida. La serie empalma el
S&P Merval y el MSCI MERVAL (ver ``scrapers/scraper_BYMA_merval.py``); la publicada sin empalmar es la
que tiene el salto del 19/10/2026 y se distingue en el nombre.
"""

from __future__ import annotations

from . import Clasificacion, Serie

FUENTE = "byma-merval"
TEMA = "Mercados financieros"
INDICADOR = "Índices bursátiles"
COBERTURA = "Generales"
_NOMBRE = "Índice bursátil · Merval"

_REGLAS = {
    "merval-cierre": _NOMBRE,
    "merval-apertura": f"{_NOMBRE} (apertura)",
    "merval-maximo": f"{_NOMBRE} (máximo)",
    "merval-minimo": f"{_NOMBRE} (mínimo)",
    "merval-cierre-var": f"{_NOMBRE} (var. % diaria)",
    "merval-cierre-publicado": f"{_NOMBRE}, publicado sin empalmar",
}


def clasificar(serie: Serie) -> Clasificacion | None:
    if serie.fuente != FUENTE or serie.variable not in _REGLAS:
        return None
    return Clasificacion(tema=TEMA, indicador=INDICADOR, cobertura=COBERTURA, nombre=_REGLAS[serie.variable])
