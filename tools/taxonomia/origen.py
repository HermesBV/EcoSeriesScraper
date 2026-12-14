"""Organismo productor y canal de cada serie (``docs/taxonomia.md``).

El organismo productor sale de ``Origen`` (lo que declara la fuente), no de
``Institución``: por datos.gob.ar llegan series del INDEC, de la UNCTAD o del BCRA que
publica el Ministerio de Economía. El canal dice por dónde las obtenemos.

``PRODUCTORES`` es una tabla de prefijos de ``Origen`` (en minúsculas, sin tildes) al nombre
corto del organismo, en orden: la primera que coincide manda. Un ``Origen`` sin fila deja
el texto de la fuente tal cual (la revisión lo informa); uno vacío, la ``Institución``.
"""

from __future__ import annotations

import unicodedata

CANAL_DIRECTO = "Descarga directa"
CANAL_DATOS_GOB = "datos.gob.ar"

PRODUCTORES = (
    ("instituto nacional de estadistica y censos", "INDEC"),
    ("banco central de la republica argentina", "BCRA"),
    ("ministerio de economia", "Ministerio de Economía"),
    ("secretaria de politica economica", "Ministerio de Economía"),
    ("secretaria de hacienda", "Ministerio de Economía"),
    ("secretaria de energia", "Ministerio de Economía"),
    ("secretaria de agricultura", "Ministerio de Economía"),
    ("ministerio de hacienda", "Ministerio de Economía"),
    ("finanzas publicas: apendice", "Ministerio de Economía"),
    ("precios: apendice", "Ministerio de Economía"),
    ("secretaria de trabajo", "Ministerio de Capital Humano"),
    ("ministerio de capital humano", "Ministerio de Capital Humano"),
    ("ministerio de trabajo", "Ministerio de Capital Humano"),
    ("administracion nacional de la seguridad social", "ANSES"),
    ("instituto interdisciplinario de economia politica", "IIEP"),
    ("centro de investigacion del ciclo economico", "CICEc (Bolsas de Comercio de Rosario y Santa Fe)"),
    ("fondo monetario internacional", "FMI"),
    ("banco mundial", "Banco Mundial"),
    ("unctad", "UNCTAD"),
    ("u.s. bureau of labor statistics", "U.S. Bureau of Labor Statistics"),
    ("banco central de brasil", "Banco Central de Brasil"),
    ("bancos centrales", "Bancos centrales"),
    ("compania administradora del mercado mayorista electrico", "CAMMESA"),
    ("asociacion de fabricas de automotores", "ADEFA"),
    ("camara argentina del acero", "Cámara Argentina del Acero"),
    ("camara de la industria aceitera", "CIARA-CEC"),
    ("camara argentina de fondos comunes de inversion", "Cámara Argentina de Fondos Comunes de Inversión"),
    ("instituto argentino de mercado de capitales", "IAMC"),
    ("bolsas y mercados argentinos", "BYMA"),
    ("mercado abierto electronico", "MAE"),
    ("universidad torcuato di tella", "UTDT"),
    ("jp morgan", "JP Morgan"),
    ("ambito financiero", "Ámbito Financiero"),
    ("direccion general de estadistica y censos - provincia de cordoba", "Estadística de Córdoba"),
    ("direccion provincial de estadistica y censos - provincia de neuquen", "Estadística de Neuquén"),
    ("direccion provincial de estadistica y censos - provincia de san luis", "Estadística de San Luis"),
    ("direccion de estadistica - provincia de tucuman", "Estadística de Tucumán"),
    ("direccion de estadisticas e investigaciones economicas (deie) - provincia de mendoza", "Estadística de Mendoza"),
    ("instituto provincial de estadistica y censos - provincia de santa fe", "Estadística de Santa Fe"),
    ("instituto provincial de estadisticas y ciencia de datos - provincia de chaco", "Estadística del Chaco"),
    ("instituto de estadistica y censos - ciudad autonoma de buenos aires", "Estadística de la Ciudad de Buenos Aires"),
)


def _plano(texto: str) -> str:
    texto = unicodedata.normalize("NFKD", " ".join(str(texto).split())).encode("ascii", "ignore").decode()
    return texto.casefold()


def productor(origen: str, institucion: str = "") -> str:
    """Nombre corto del organismo que produce la serie."""
    clave = _plano(origen or "")
    if not clave:
        return institucion or ""
    for prefijo, nombre in PRODUCTORES:
        if clave.startswith(prefijo):
            return nombre
    return " ".join(str(origen).split())


def conocido(origen: str) -> bool:
    clave = _plano(origen or "")
    return not clave or any(clave.startswith(prefijo) for prefijo, _ in PRODUCTORES)


def canal(fuente: str) -> str:
    return CANAL_DATOS_GOB if fuente == "datos.gob.ar" else CANAL_DIRECTO
