"""Calendario del CICEc: la próxima publicación de los índices ICA-ARG e ILA-ARG.

El CICEc no tiene un calendario aparte: su Excel mensual (``Data_ARG_AAAAMM.xlsx``) dice en la
hoja «Indice» la fecha de la última actualización y la próxima. Se lee el último Excel que bajó
``scrapers/scraper_CICEC_indices_compuestos.py`` (corre antes, en la misma corrida): no pide nada
a la red. La última actualización difundió el último mes con dato de la hoja «CICEC»; la próxima,
el mes siguiente.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

from tools.calendario.modelo import MESES, Lectura, Publicacion

INSTITUCION = "CICEc"
CALENDARIO = "https://cicec.ar/base-de-datos"
CARPETA = Path(__file__).resolve().parents[2] / "fuentes_BD" / "CICEC" / "IndicesCompuestos"
CODIGOS = ("cicec",)
TITULO = "Índices compuestos del ciclo económico (ICA-ARG e ILA-ARG)"


def _fecha(valor: object) -> date | None:
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    return None


def leer(filas_indice: list[tuple], ultimo_mes: pd.Timestamp) -> list[Publicacion]:
    """Las dos publicaciones que anuncia la hoja «Indice»: la última y la próxima."""
    fechas = {}
    for fila in filas_indice[:12]:
        celdas = [c for c in fila if c is not None]
        for i, celda in enumerate(celdas[:-1]):
            texto = " ".join(str(celda).split()).casefold()
            if texto.startswith("última actualización") and _fecha(celdas[i + 1]):
                fechas["ultima"] = _fecha(celdas[i + 1])
            elif texto.startswith("próxima fecha de publicación") and _fecha(celdas[i + 1]):
                fechas["proxima"] = _fecha(celdas[i + 1])
    if "proxima" not in fechas:
        raise ValueError("El Excel del CICEc no trae la próxima fecha de publicación")
    publicaciones = []
    for clave, periodo in (("ultima", ultimo_mes), ("proxima", ultimo_mes + pd.DateOffset(months=1))):
        if clave in fechas:
            titulo = f"{TITULO}. {MESES[periodo.month - 1]} de {periodo.year}"
            publicaciones.append(Publicacion(INSTITUCION, titulo, fechas[clave], None, periodo, CODIGOS, CALENDARIO))
    return publicaciones


def descargar(hoy: date) -> Lectura:
    from openpyxl import load_workbook

    from scrapers.scraper_CICEC_indices_compuestos import HOJA_FUENTE, leer_hoja

    archivos = sorted(CARPETA.glob("Data_ARG_*.xlsx"))
    if not archivos:
        raise FileNotFoundError("Todavía no se bajó ningún Excel del CICEc")
    libro = load_workbook(archivos[-1], read_only=True, data_only=True)
    try:
        indice = [tuple(f) for f in libro["Indice"].iter_rows(max_row=12, max_col=8, values_only=True)]
        filas = [tuple(f) + (None,) * 12 for f in libro[HOJA_FUENTE].iter_rows(max_col=12, values_only=True)]
    finally:
        libro.close()
    publicaciones = leer(indice, leer_hoja(filas)["fecha"].max())
    fechas = [p.fecha for p in publicaciones]
    return Lectura(INSTITUCION, CALENDARIO, publicaciones, min(fechas), max(fechas) + timedelta(days=1))
