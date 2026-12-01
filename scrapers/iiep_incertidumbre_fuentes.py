"""Las quince variables del índice de incertidumbre del IIEP, desde sus fuentes.

``variables()`` baja los insumos de cada fuente (con caché en ``fuentes_BD/IIEP/Incertidumbre/``) y
devuelve, por mes, ``x``: la transformación mensual previa al z (``tools.incertidumbre``), con el nombre
de la columna de «Variables Procesadas» del Excel de los autores, más el nivel (0–100) de cada término
de Google Trends con el nombre de la hoja «Mensual». No escribe la base: la usa
``scrapers/scraper_IIEP_incertidumbre.py``, que reancla cada variable a la muestra del documento.

Fuentes (las de la hoja «Índice Fuentes»):

- A3500: BCRA, ``com3500.xls``. BAIBAR y BADLAR (privados, pesos): BCRA, ``diar_cal.xls`` y
  ``diar_pas.xls`` (este pesa ~65 MB y ocupa ~220 MB al leerlo).
- Blue y riesgo país: la API de los históricos de Ámbito. El blue es el punto medio entre compra y
  venta de la última cotización del día (el scraper de Ámbito promedia el día y no reproduce el Excel);
  el riesgo país da además la grilla de días de la hoja «Diaria».
- VIX: FRED, VIXCLS.
- MERVAL: hasta 2026-06, el promedio mensual de Garman–Klass del Excel (congelado en
  ``iiep_incertidumbre_historia.json``: Yahoo ``^MERV`` ya no tiene historia); después, el OHLC de
  Ámbito (``.merv``, depurado) y, desde que el S&P Merval dejó de publicarse (16/10/2026), la foto diaria
  del MSCI MERVAL de BYMA, que se acumula en la caché corrida a corrida.
- IPC: hasta 2016-12, la variación empalmada del Excel (congelada); desde 2017-01, el INDEC nacional
  (``sh_ipc_divisiones.xls``).
- ICC e ICG: los Excel de la UTDT (el enlace cambia con cada actualización y se busca en la página).
- EPU: policyuncertainty.com (``EPU_LATAM.xlsx``, que aloja el Banco de España).
- Google Trends: hasta 2025-12, los niveles del Excel (congelados); después, el endpoint de la web, un
  término por consulta, geo AR, desde 2004-01, llevado a la escala del Excel con la razón de los últimos
  60 meses en común (``tools.incertidumbre.empalmarTrends``). Se refresca a lo sumo cada ``DIAS_TRENDS``
  días y sin el mes en curso (Trends lo marca parcial), un término cada ``PAUSA_TRENDS`` segundos, con
  reintentos espaciados ante un 429, un 5xx o un corte de red. Si Google bloquea, no se insiste: se corta,
  se usa la caché (o los CSV que alguien baje a mano de trends.google.com a
  ``fuentes_BD/IIEP/Incertidumbre/trends_manual/``) y no se le vuelve a pedir por ``HORAS_PAUSA_TRENDS``
  horas; la corrida siguiente sigue con los términos que faltan.

Si una fuente falla y no hay caché, sus columnas quedan vacías y se imprime un AVISO: el resto sale igual.
"""

from __future__ import annotations

import csv
import datetime as dt
import email.utils
import io
import json
import re
import time
from pathlib import Path
from typing import Callable
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import requests

from tools import incertidumbre as inc

RAIZ = Path(__file__).resolve().parents[1]
CARPETA = RAIZ / "fuentes_BD" / "IIEP" / "Incertidumbre"
HISTORIA = Path(__file__).with_name("iiep_incertidumbre_historia.json")
# Copia versionada de los doce términos de Google Trends (bajada el 30/11/2026): la usa una máquina sin copia
# propia (la primera corrida en un servidor nuevo) para no depender de que Google responda ese día.
SEMILLA_TRENDS = Path(__file__).with_name("iiep_incertidumbre_trends")
AGENTE = {"User-Agent": "SeriesMacro-scraper"}
TIEMPO = (20, 240)

URL_A3500 = "https://www.bcra.gob.ar/pdfs/publicacionesestadisticas/com3500.xls"
URL_BAIBAR = "https://www.bcra.gob.ar/archivos/Pdfs/PublicacionesEstadisticas/diar_cal.xls"
URL_BADLAR = "https://www.bcra.gob.ar/archivos/Pdfs/PublicacionesEstadisticas/diar_pas.xls"
URL_AMBITO = "https://mercados.ambito.com/{ruta}/historico-general/{desde:%Y-%m-%d}/{hasta:%Y-%m-%d}"
PAGINA_BLUE = "https://www.ambito.com/contenidos/dolar-informal-historico.html"
PAGINA_RIESGO = "https://www.ambito.com/contenidos/riesgo-pais-historico.html"
PAGINA_MERVAL = "https://www.ambito.com/contenidos/merval-historico.html"
URL_FRED = "https://fred.stlouisfed.org/graph/fredgraph.csv"
URL_BYMA = "https://open.bymadata.com.ar/vanoms-be-core/rest/api/bymadata/free/index-price"
# Histórico diario (OHLC) que usa el gráfico de BYMA Data. Bajo MMSCI pega el S&P Merval (hasta el 16/10/2026)
# y el MSCI MERVAL (desde el 19/10/2026, base 100.000) sin empalmar el nivel: Garman–Klass usa razones del
# mismo día, así que no hace falta; del histórico se toma sólo el MSCI MERVAL.
URL_BYMA_HISTORIA = ("https://open.bymadata.com.ar/vanoms-be-core/rest/api/bymadata/free/chart/"
                     "index-historical-series/history")
SIMBOLO_BYMA = "MMSCI"
INICIO_MSCI_MERVAL = pd.Timestamp("2026-10-19")
DIAS_POR_PEDIDO_BYMA = 90   # un pedido de muchos años da error
URL_IPC = "https://www.indec.gob.ar/ftp/cuadros/economia/sh_ipc_divisiones.xls"
URL_ICC = "https://www.utdt.edu/listado_contenidos.php?id_item_menu=16458"
URL_ICG = "https://www.utdt.edu/listado_contenidos.php?id_item_menu=28756"
URL_EPU = "https://policyuncertainty.com/latam_monthly.html"
URL_EPU_RESPALDO = ("https://www.bde.es/f/webbe/SES/AnalisisEconomico/AnalisisEconomico/"
                    "America_latina/Publicaciones/EPU_LATAM.xlsx")
URL_TRENDS_INICIO = "https://trends.google.com/trends/?geo=AR"
URL_TRENDS_EXPLORE = "https://trends.google.com/trends/api/explore"
URL_TRENDS_SERIE = "https://trends.google.com/trends/api/widgetdata/multiline"
DESDE_AMBITO = dt.date(2001, 1, 1)
DESDE_MERVAL_NUEVO = pd.Timestamp("2026-07-01")
DIAS_TRENDS = 7
PAUSA_TRENDS = 65  # segundos entre un término y el siguiente
PAUSA_WIDGET_TRENDS = 5  # segundos entre un pedido y el siguiente dentro de un mismo término
INTENTOS_TRENDS = 4  # pedidos por URL ante un 429, un 5xx o un corte de red
ESPERA_TRENDS = 60  # primera espera de un reintento; después se duplica (60, 120, 240 s)
TOPE_ESPERA_TRENDS = 600  # ninguna espera pasa de diez minutos; si Google pide más, se corta
HORAS_PAUSA_TRENDS = 6  # tras un bloqueo no se le pide a Google antes de esto (o de lo que pida Retry-After)
VALOR_MENOR_A_1 = 0.5

# Columna de «Variables Procesadas» que corresponde a cada variable.
COLUMNAS = {
    "ipc": "IPC (Z)", "ucsv": "Incertidumbre IPC", "icc": "ICC (Z)", "icg": "ICG (Z)",
    "a3500": "Volatilidad A3500", "blue": "Volatilidad Blue", "brecha": "Brecha (Z)",
    "baibar": "BAIBAR (Z)", "badlar": "BADLAR (Z)", "merval": "IMV (GK - Z)", "embi": "EMBI (Z)",
    "embi_vol": "EMBI Var (Z)", "vix": "VIXCLS (Z)", "epu": "EPU (Z)", "gt": "GT (Z)",
}
COLUMNAS_GT = {termino: f"GT '{termino}'" for termino in inc.TERMINOS_GT}


class BloqueoTrends(RuntimeError):
    """Google Trends respondió con un bloqueo (429 que sigue, captcha o «unusual traffic»). No se esquiva.

    ``espera``: los segundos que pidió Google en ``Retry-After``, si los pidió.
    """

    def __init__(self, mensaje: str, espera: float | None = None) -> None:
        super().__init__(mensaje)
        self.espera = espera


# ----------------------------------------------------------------------------- descarga

def _bajar(url: str, nombre: str, refrescar: bool = True, *, params: dict | None = None,
           referer: str | None = None, edad_maxima: dt.timedelta | None = None) -> Path:
    """Baja ``url`` a la caché de forma atómica y devuelve la ruta.

    Sin ``refrescar`` (o si la copia es más nueva que ``edad_maxima``) reusa la copia. Si la descarga
    falla y hay copia, la reusa con un aviso; si no, propaga el error.
    """
    destino = CARPETA / nombre
    if destino.is_file() and destino.stat().st_size:
        edad = dt.datetime.now() - dt.datetime.fromtimestamp(destino.stat().st_mtime)
        if not refrescar or (edad_maxima is not None and edad < edad_maxima):
            return destino
    CARPETA.mkdir(parents=True, exist_ok=True)
    temporal = destino.with_name("." + destino.name + ".parcial")
    cabeceras = dict(AGENTE, **({"Referer": referer} if referer else {}))
    try:
        with requests.get(url, params=params, headers=cabeceras, timeout=TIEMPO, stream=True) as respuesta:
            respuesta.raise_for_status()
            with temporal.open("wb") as archivo:
                for bloque in respuesta.iter_content(1 << 16):
                    archivo.write(bloque)
        _verificarFormato(temporal, nombre)
        temporal.replace(destino)
    except (OSError, ValueError, requests.RequestException) as error:
        temporal.unlink(missing_ok=True)
        if not destino.is_file():
            raise
        print(f"AVISO incertidumbre: falló la descarga de {nombre} ({error}); se reutiliza la copia anterior")
    return destino


_FIRMAS = {".xls": (b"\xd0\xcf\x11\xe0",), ".xlsx": (b"PK",), ".json": (b"[", b"{"), ".csv": (b"observation_date",)}


def _verificarFormato(ruta: Path, nombre: str) -> None:
    """Rechaza una descarga que no tiene la forma esperada (p. ej. una página de error con HTTP 200),
    para no pisar una copia buena."""
    firmas = _FIRMAS.get(Path(nombre).suffix.lower())
    if firmas and not ruta.read_bytes()[:64].lstrip().startswith(firmas):
        raise ValueError(f"la descarga de {nombre} no tiene el formato esperado")


def _numeroAr(texto: object) -> float:
    """«2.843.310,56» → 2843310.56."""
    return float(str(texto).strip().replace(".", "").replace(",", "."))


def _tablaAmbito(ruta: Path) -> pd.DataFrame:
    """El JSON de los históricos de Ámbito ([["Fecha", …], …], de lo más nuevo a lo más viejo)."""
    filas = json.loads(ruta.read_text(encoding="utf-8"))
    if not isinstance(filas, list) or len(filas) < 2 or not isinstance(filas[0], list):
        raise ValueError(f"Ámbito no devolvió una tabla en {ruta.name}")
    tabla = pd.DataFrame(filas[1:], columns=[str(c) for c in filas[0]])
    fechas = tabla["Fecha"].astype(str).str.replace("/", "-", regex=False)
    tabla["Fecha"] = pd.to_datetime(fechas, format="%d-%m-%Y", errors="coerce")
    return tabla.dropna(subset=["Fecha"])


def leerBlue(ruta: Path) -> pd.Series:
    """Punto medio compra/venta de la primera fila de cada día (la última cotización, el cierre)."""
    tabla = _tablaAmbito(ruta)
    medio = (tabla["Compra"].map(_numeroAr) + tabla["Venta"].map(_numeroAr)) / 2
    return medio.groupby(tabla["Fecha"]).first().sort_index().rename("blue")


def leerRiesgoPais(ruta: Path) -> pd.Series:
    """Riesgo país en puntos básicos (promedio si una fecha viene dos veces)."""
    tabla = _tablaAmbito(ruta)
    return tabla["Puntos"].map(_numeroAr).groupby(tabla["Fecha"]).mean().sort_index().rename("embi")


def leerMervalAmbito(ruta: Path) -> pd.DataFrame:
    """OHLC del Merval de Ámbito (open, high, low, close)."""
    tabla = _tablaAmbito(ruta)
    ohlc = pd.DataFrame({"open": tabla["Apertura"].map(_numeroAr), "high": tabla["Max."].map(_numeroAr),
                         "low": tabla["Min."].map(_numeroAr), "close": tabla["Ultimo"].map(_numeroAr)})
    return ohlc.groupby(tabla["Fecha"]).mean().sort_index()


def leerA3500(ruta: Path) -> pd.Series:
    """Hoja 1 de ``com3500.xls``: fecha (serial de Excel) en la columna C y valor en la D."""
    import xlrd
    hoja = xlrd.open_workbook(ruta, on_demand=True).sheet_by_index(0)
    fechas, valores = [], []
    for fila in range(hoja.nrows):
        fecha, valor = hoja.cell_value(fila, 2), hoja.cell_value(fila, 3)
        if isinstance(fecha, float) and isinstance(valor, float) and valor > 0:
            fechas.append(fecha)
            valores.append(valor)
    serie = pd.Series(valores, index=pd.to_datetime(fechas, unit="D", origin="1899-12-30"), name="a3500")
    return serie[~serie.index.duplicated(keep="last")].sort_index()


def leerSerieBcra(ruta: Path, hoja: str, codigo: str) -> pd.Series:
    """Una serie de los libros ``diar_*.xls`` del BCRA: la fila con los códigos y fechas dd/mm/aaaa."""
    import xlrd
    libro = xlrd.open_workbook(ruta, on_demand=True)
    try:
        datos = libro.sheet_by_name(hoja)
        fila_codigos = next(f for f in range(min(datos.nrows, 40)) if codigo in datos.row_values(f))
        columna = datos.row_values(fila_codigos).index(codigo)
        fechas, valores = [], []
        for fila in range(fila_codigos + 1, datos.nrows):
            fecha, valor = datos.cell_value(fila, 0), datos.cell_value(fila, columna)
            if isinstance(valor, float) and isinstance(fecha, str) and len(fecha) == 10:
                fechas.append(fecha)
                valores.append(valor)
    finally:
        libro.release_resources()
    serie = pd.Series(valores, index=pd.to_datetime(fechas, format="%d/%m/%Y", errors="coerce"), name=codigo)
    serie = serie[serie.index.notna()]
    return serie[~serie.index.duplicated(keep="last")].sort_index()


def leerVix(ruta: Path) -> pd.Series:
    """CSV de FRED (observation_date, VIXCLS); sin los días vacíos."""
    datos = pd.read_csv(ruta)
    if list(datos.columns) != ["observation_date", "VIXCLS"]:
        raise ValueError(f"Columnas inesperadas en FRED: {list(datos.columns)}")
    valores = pd.to_numeric(datos["VIXCLS"], errors="coerce").to_numpy()
    return pd.Series(valores, index=pd.to_datetime(datos["observation_date"]), name="vix").dropna().sort_index()


def leerIndiceIpc(ruta: Path) -> pd.Series:
    """IPC nivel general, total nacional (hoja «Índices IPC Cobertura Nacional»), por mes."""
    import xlrd
    libro = xlrd.open_workbook(str(ruta))
    hoja = libro.sheet_by_name("Índices IPC Cobertura Nacional")
    fila_fechas = fila_nivel = None
    for fila in range(hoja.nrows):
        rotulo = str(hoja.cell_value(fila, 0)).strip()
        if fila_fechas is None and rotulo == "Total nacional":
            fila_fechas = fila
        elif fila_fechas is not None and rotulo == "Nivel general":
            fila_nivel = fila
            break
    if fila_fechas is None or fila_nivel is None:
        raise ValueError("no se encontró «Total nacional» / «Nivel general» en el IPC del INDEC")
    datos: dict[pd.Timestamp, float] = {}
    for columna in range(1, hoja.ncols):
        fecha, valor = hoja.cell_value(fila_fechas, columna), hoja.cell_value(fila_nivel, columna)
        if isinstance(fecha, float) and isinstance(valor, float):
            datos[pd.Timestamp(xlrd.xldate_as_datetime(fecha, libro.datemode)).to_period("M").to_timestamp()] = valor
    return pd.Series(datos, name="ipc").sort_index()


_MESES = {"ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6, "jul": 7, "ago": 8,
          "sep": 9, "set": 9, "oct": 10, "nov": 11, "dic": 12}


def _fechaUtdt(celda: object, modo: int) -> pd.Timestamp | None:
    """Las planillas de la UTDT mezclan seriales de Excel y textos como «abr.-22» o «Dic-07»."""
    import xlrd
    if isinstance(celda, float) and celda > 20000:
        fecha = xlrd.xldate_as_datetime(celda, modo)
        return pd.Timestamp(fecha.year, fecha.month, 1)
    if isinstance(celda, str):
        hallado = re.fullmatch(r"\s*([a-záéíóú]{3})[a-z]*\.?[-/ ](\d{2,4})\s*", celda.lower())
        if hallado and hallado.group(1) in _MESES:
            anio = int(hallado.group(2))
            return pd.Timestamp(anio + (2000 if anio < 100 else 0), _MESES[hallado.group(1)], 1)
    return None


def _sinHuecos(serie: pd.Series) -> pd.Series:
    huecos = pd.date_range(serie.index[0], serie.index[-1], freq="MS").difference(serie.index)
    if len(huecos):
        raise ValueError(f"{serie.name} con meses faltantes: {[f'{h:%Y-%m}' for h in huecos]}")
    return serie


def leerIcc(ruta: Path) -> pd.Series:
    """Columna «Nacional» de la hoja «Desagregación por regiones» (la de subíndices difiere por redondeo)."""
    import xlrd
    libro = xlrd.open_workbook(str(ruta))
    hoja = libro.sheet_by_name("Desagregación por regiones")
    columna = next(c for c in range(hoja.ncols) if str(hoja.cell_value(1, c)).strip().lower() == "nacional")
    datos: dict[pd.Timestamp, float] = {}
    for fila in range(hoja.nrows):
        fecha, valor = _fechaUtdt(hoja.cell_value(fila, 0), libro.datemode), hoja.cell_value(fila, columna)
        if fecha is not None and isinstance(valor, float):
            if fecha in datos:
                raise ValueError(f"ICC con mes repetido: {fecha:%Y-%m}")
            datos[fecha] = valor
    return _sinHuecos(pd.Series(datos, name="icc", dtype=float).sort_index())


def leerIcg(ruta: Path) -> pd.Series:
    """La fila «ICG» de cada hoja, con las fechas en la fila de los encabezados."""
    import xlrd
    libro = xlrd.open_workbook(str(ruta))
    datos: dict[pd.Timestamp, float] = {}
    for hoja in libro.sheets():
        fila_icg = next((f for f in range(hoja.nrows) if str(hoja.cell_value(f, 1)).strip().upper() == "ICG"), None)
        if fila_icg is None:
            continue
        fila_fechas = max(f for f in range(fila_icg)
                          if sum(_fechaUtdt(hoja.cell_value(f, c), libro.datemode) is not None
                                 for c in range(hoja.ncols)) > 3)
        for columna in range(hoja.ncols):
            fecha = _fechaUtdt(hoja.cell_value(fila_fechas, columna), libro.datemode)
            valor = hoja.cell_value(fila_icg, columna)
            if fecha is not None and isinstance(valor, float):
                datos[fecha] = valor
    return _sinHuecos(pd.Series(datos, name="icg", dtype=float).sort_index())


def leerEpu(ruta: Path) -> pd.DataFrame:
    """Hoja «data_LATAM»: EPU de Argentina y Brasil, prensa local y extranjera."""
    import openpyxl
    libro = openpyxl.load_workbook(ruta, read_only=True, data_only=True)
    try:
        filas = libro["data_LATAM"].iter_rows(values_only=True)
        encabezado = list(next(filas))
        posiciones = [encabezado.index(c) for c in inc.COLUMNAS_EPU]
        datos = {pd.Timestamp(f[0].year, f[0].month, 1): [f[p] for p in posiciones]
                 for f in filas if isinstance(f[0], dt.datetime)}
    finally:
        libro.close()
    tabla = pd.DataFrame.from_dict(datos, orient="index", columns=list(inc.COLUMNAS_EPU), dtype=float)
    return tabla.sort_index().dropna(how="any")


def _enlace(pagina: str, patron: str) -> Callable[[], str]:
    """Busca en ``pagina`` el primer enlace que cumple ``patron`` (los de la UTDT cambian cada mes)."""
    def buscar() -> str:
        respuesta = requests.get(pagina, headers=AGENTE, timeout=TIEMPO)
        respuesta.raise_for_status()
        hallado = re.search(patron, respuesta.content.decode("latin-1", errors="replace"), re.I)
        if not hallado:
            raise ValueError(f"no se encontró el archivo enlazado en {pagina}")
        return urljoin(pagina, hallado.group(1))
    return buscar


def _bajarEnlazado(buscar: Callable[[], str], nombre: str, refrescar: bool) -> Path:
    """Como ``_bajar``, pero la URL sale de una página; si la página falla, se reusa la copia."""
    if not refrescar and (CARPETA / nombre).is_file():
        return CARPETA / nombre
    try:
        url = buscar()
    except (requests.RequestException, ValueError) as error:
        if (CARPETA / nombre).is_file():
            print(f"AVISO incertidumbre: no se encontró el enlace de {nombre} ({error}); se reutiliza la copia anterior")
            return CARPETA / nombre
        raise
    return _bajar(url, nombre, refrescar)


# ----------------------------------------------------------------------------- MERVAL: BYMA

def parsearByma(texto: str, simbolo: str = SIMBOLO_BYMA) -> pd.DataFrame:
    """La foto del día de ``index-price`` de BYMA → una fila OHLC (apertura = cierre anterior)."""
    fila = next((d for d in json.loads(texto)["data"] if d.get("symbol") == simbolo), None)
    if fila is None:
        raise ValueError(f"BYMA no trae {simbolo}")
    fecha = pd.Timestamp(fila["date"]).tz_localize(None).normalize() if pd.Timestamp(fila["date"]).tzinfo \
        else pd.Timestamp(fila["date"]).normalize()
    dia = pd.DataFrame([{"open": float(fila["previousClosingPrice"]), "high": float(fila["highValue"]),
                         "low": float(fila["minValue"]), "close": float(fila["closingPrice"])}],
                       index=pd.DatetimeIndex([fecha], name="fecha"))
    if not _ohlcValido(dia).all():
        # BYMA a veces da cierre 0 con el mercado abierto: ese día no se guarda.
        raise ValueError(f"BYMA dio un dato inválido para {fecha:%Y-%m-%d} ({dia.iloc[0].to_dict()})")
    return dia


def _ohlcValido(datos: pd.DataFrame) -> pd.Series:
    """Filas con apertura, máximo, mínimo y cierre positivos y un rango coherente."""
    positivos = (datos[["open", "high", "low", "close"]] > 0).all(axis=1)
    return positivos & (datos["high"] >= datos["low"])


def acumularByma(refrescar: bool = True) -> pd.DataFrame:
    """Suma la foto de hoy del MSCI MERVAL a ``msci_merval_diario.csv`` y devuelve lo acumulado."""
    archivo = CARPETA / "msci_merval_diario.csv"
    acumulado = (pd.read_csv(archivo, index_col="fecha", parse_dates=["fecha"]) if archivo.is_file()
                 else pd.DataFrame(columns=["open", "high", "low", "close"], index=pd.DatetimeIndex([], name="fecha")))
    if refrescar:
        try:
            respuesta = requests.post(URL_BYMA, json={}, headers=AGENTE, timeout=TIEMPO)
            respuesta.raise_for_status()
            hoy = parsearByma(respuesta.text)
            acumulado = pd.concat([acumulado[~acumulado.index.isin(hoy.index)], hoy]).sort_index()
            CARPETA.mkdir(parents=True, exist_ok=True)
            temporal = archivo.with_name("." + archivo.name + ".parcial")
            acumulado.to_csv(temporal)
            temporal.replace(archivo)
        except (requests.RequestException, ValueError, KeyError) as error:
            print(f"AVISO incertidumbre: no se pudo tomar el MSCI MERVAL de BYMA ({error})")
    acumulado = acumulado.astype(float)
    return acumulado[_ohlcValido(acumulado)]


def parsearHistoriaByma(texto: str) -> pd.DataFrame:
    """El histórico de BYMA (formato de gráfico: listas t, o, h, l, c) → OHLC diario del MSCI MERVAL.

    ``t`` es la medianoche de Buenos Aires. Se descartan los días con datos inválidos (cierre 0, rango al
    revés) y los anteriores al MSCI MERVAL. La apertura es la que da BYMA (el cierre anterior; el 19/10/2026,
    la base 100.000)."""
    datos = json.loads(texto)
    if datos.get("s") == "no_data":
        return pd.DataFrame(columns=["open", "high", "low", "close"], index=pd.DatetimeIndex([], name="fecha"))
    if datos.get("s") != "ok":
        raise ValueError(f"BYMA respondió «{datos.get('s')}» al histórico")
    fechas = (pd.to_datetime(datos["t"], unit="s", utc=True).tz_convert("America/Argentina/Buenos_Aires")
              .normalize().tz_localize(None))
    tabla = pd.DataFrame({"open": datos["o"], "high": datos["h"], "low": datos["l"], "close": datos["c"]},
                         index=pd.DatetimeIndex(fechas, name="fecha"), dtype=float)
    tabla = tabla[tabla.index >= INICIO_MSCI_MERVAL]
    return tabla[_ohlcValido(tabla)].sort_index()


def historiaByma(refrescar: bool = True, hoy: dt.date | None = None) -> pd.DataFrame:
    """OHLC diario del MSCI MERVAL desde el 19/10/2026: la copia en ``msci_merval_historia.csv`` más lo que
    falte, pedido al histórico de BYMA en tramos (desde unos días antes del último guardado, para corregir)."""
    archivo = CARPETA / "msci_merval_historia.csv"
    copia = (pd.read_csv(archivo, index_col="fecha", parse_dates=["fecha"]).astype(float) if archivo.is_file()
             else pd.DataFrame(columns=["open", "high", "low", "close"], index=pd.DatetimeIndex([], name="fecha")))
    if refrescar:
        hoy = hoy or dt.date.today()
        desde = max(INICIO_MSCI_MERVAL, (copia.index.max() - pd.Timedelta(days=10)) if len(copia) else INICIO_MSCI_MERVAL)
        nuevos = []
        try:
            while desde.date() <= hoy:
                hasta = min(desde + pd.Timedelta(days=DIAS_POR_PEDIDO_BYMA), pd.Timestamp(hoy) + pd.Timedelta(days=1))
                parametros = {"symbol": SIMBOLO_BYMA, "resolution": "D", "from": int(desde.timestamp()),
                              "to": int(hasta.timestamp())}
                respuesta = requests.get(URL_BYMA_HISTORIA, params=parametros, headers=AGENTE, timeout=TIEMPO)
                respuesta.raise_for_status()
                nuevos.append(parsearHistoriaByma(respuesta.text))
                desde = hasta
            tramo = pd.concat(nuevos) if nuevos else copia.iloc[0:0]
            tramo = tramo[tramo.index < pd.Timestamp(hoy)]   # el día en curso todavía no cerró
            copia = pd.concat([copia[~copia.index.isin(tramo.index)], tramo]).sort_index()
            CARPETA.mkdir(parents=True, exist_ok=True)
            temporal = archivo.with_name("." + archivo.name + ".parcial")
            copia.to_csv(temporal)
            temporal.replace(archivo)
        except (requests.RequestException, ValueError, KeyError) as error:
            print(f"AVISO incertidumbre: no se pudo actualizar el MSCI MERVAL de BYMA ({type(error).__name__}); "
                  "se usa la copia anterior")
    return copia[_ohlcValido(copia)] if len(copia) else copia


# ----------------------------------------------------------------------------- Google Trends

def _jsonTrends(texto: str) -> dict:
    """Quita el prefijo «)]}'» que antepone Trends."""
    return json.loads(texto[texto.index("{"):])


def _retryAfter(respuesta: requests.Response) -> float | None:
    """Los segundos que pide ``Retry-After`` (en segundos o como fecha HTTP), o None si no lo trae."""
    valor = respuesta.headers.get("Retry-After", "").strip()
    if not valor:
        return None
    if valor.isdigit():
        return float(valor)
    try:
        fecha = email.utils.parsedate_to_datetime(valor)
    except (TypeError, ValueError):
        return None
    if fecha.tzinfo is None:
        fecha = fecha.replace(tzinfo=dt.timezone.utc)
    return max(0.0, (fecha - dt.datetime.now(dt.timezone.utc)).total_seconds())


def _pedirTrends(sesion: requests.Session, url: str, params: dict | None) -> requests.Response:
    """GET con hasta ``INTENTOS_TRENDS`` pedidos ante un 429, un 5xx o un corte de red.

    Entre pedidos espera ``ESPERA_TRENDS`` segundos y el doble cada vez, sin pasar de
    ``TOPE_ESPERA_TRENDS``; ante un 429, al menos lo que pida ``Retry-After``. Es un bloqueo, y no se
    reintenta: un captcha o «unusual traffic», un 429 que pide esperar más que el tope y un 429 que sigue
    en el último intento (o que termina en un corte: Google a veces cierra la conexión tras varios 429).
    Un corte de red o un 5xx que siguen en el último intento, sin un 429 antes, se propagan.
    """
    hubo429 = False
    for intento in range(1, INTENTOS_TRENDS + 1):
        espera = min(ESPERA_TRENDS * 2 ** (intento - 1), TOPE_ESPERA_TRENDS)
        ultimo = intento == INTENTOS_TRENDS
        try:
            respuesta = sesion.get(url, params=params, timeout=(20, 60))
        except (requests.Timeout, requests.ConnectionError) as error:
            if ultimo and hubo429:
                raise BloqueoTrends(f"corte de conexión después de un 429 ({error})") from error
            if ultimo:
                raise
            motivo = type(error).__name__
        else:
            texto = respuesta.text[:3000].lower()
            cuando = f"HTTP {respuesta.status_code} a las {dt.datetime.now():%Y-%m-%d %H:%M}"
            if "unusual traffic" in texto or "captcha" in texto or "/sorry/" in respuesta.url:
                raise BloqueoTrends(f"{cuando}: {respuesta.text[:300]!r}")
            if respuesta.status_code == 429:
                hubo429 = True
                pedida = _retryAfter(respuesta)
                if pedida is not None and pedida > TOPE_ESPERA_TRENDS:
                    raise BloqueoTrends(f"{cuando}, pide esperar {pedida:.0f} s", pedida)
                if ultimo:
                    raise BloqueoTrends(f"{cuando}, tras {INTENTOS_TRENDS} intentos", pedida)
                espera = max(espera, pedida or 0.0)
                motivo = "HTTP 429" + (f" (Retry-After {pedida:.0f} s)" if pedida is not None else "")
            elif respuesta.status_code >= 500 and not ultimo:
                motivo = f"HTTP {respuesta.status_code}"
            else:
                respuesta.raise_for_status()
                return respuesta
        print(f"Google Trends: {motivo}; reintento {intento} de {INTENTOS_TRENDS - 1} en {espera:.0f} s")
        time.sleep(espera)
    raise RuntimeError("inalcanzable")


def parsearTrends(texto: str, termino: str) -> pd.Series:
    """La respuesta de ``widgetdata/multiline`` → la serie mensual 0–100, sin el mes parcial."""
    filas = [f for f in _jsonTrends(texto)["default"]["timelineData"] if not f.get("isPartial")]
    fechas = pd.to_datetime([int(f["time"]) for f in filas], unit="s").to_period("M").to_timestamp()
    valores = [VALOR_MENOR_A_1 if f.get("formattedValue", [""])[0] == "<1" else float(f["value"][0]) for f in filas]
    return pd.Series(valores, index=pd.DatetimeIndex(fechas, name="fecha"), name=termino, dtype=float)


def bajarTermino(sesion: requests.Session, termino: str) -> pd.Series:
    """Un término, geo AR, de 2004-01-01 a hoy: escalado a su propio máximo, como en el Excel."""
    pedido = {"comparisonItem": [{"keyword": termino, "geo": "AR", "time": f"2004-01-01 {dt.date.today()}"}],
              "category": 0, "property": ""}
    explorar = _jsonTrends(_pedirTrends(sesion, URL_TRENDS_EXPLORE,
                                        {"hl": "es-AR", "tz": "180", "req": json.dumps(pedido)}).text)
    widget = next(w for w in explorar["widgets"] if w.get("id") == "TIMESERIES")
    time.sleep(PAUSA_WIDGET_TRENDS)
    texto = _pedirTrends(sesion, URL_TRENDS_SERIE, {"hl": "es-AR", "tz": "180", "token": widget["token"],
                                                    "req": json.dumps(widget["request"], separators=(",", ":"))}).text
    serie = parsearTrends(texto, termino)
    if serie.dropna().empty:
        raise ValueError("la respuesta no trae meses")
    return serie


def leerCsvTrends(texto: str) -> pd.Series:
    """El CSV «Interés a lo largo del tiempo» de la web (``Mes,<término>: (Argentina)``; «<1» = 0,5)."""
    lineas = texto.lstrip("﻿").splitlines()
    separador = ";" if any(l.count(";") > l.count(",") for l in lineas if l.strip()) else ","
    filas = list(csv.reader(io.StringIO("\n".join(lineas)), delimiter=separador))
    encabezados = {"mes", "month", "semana", "week", "día", "dia", "day", "time", "tiempo", "fecha"}
    inicio = next((i for i, f in enumerate(filas) if len(f) >= 2 and f[0].strip().lower() in encabezados), None)
    if inicio is None:
        raise ValueError("no se encontró el encabezado «Mes,<término>: (Argentina)»")
    termino = filas[inicio][1].split(":")[0].strip()
    fechas, valores = [], []
    for fila in filas[inicio + 1:]:
        if len(fila) >= 2 and fila[0].strip():
            fechas.append(pd.Timestamp(fila[0].strip()[:10]).to_period("M").to_timestamp())
            celda = fila[1].strip()
            valores.append(VALOR_MENOR_A_1 if celda == "<1" else (float(celda) if celda else np.nan))
    serie = pd.Series(valores, index=pd.DatetimeIndex(fechas, name="fecha"), name=termino, dtype=float)
    return serie[serie.index < pd.Timestamp(dt.date.today().replace(day=1))]  # el CSV no marca el mes parcial


def _rutaTrends(termino: str) -> Path:
    return CARPETA / "trends" / f"{termino.replace(' ', '_')}.csv"


def _pausaTrends() -> dt.datetime | None:
    """Hasta cuándo no se le pide a Google tras el último bloqueo (``trends/bloqueo.txt``), o None."""
    try:
        primera = (CARPETA / "trends" / "bloqueo.txt").read_text(encoding="utf-8").split("\t", 1)[0]
        return dt.datetime.fromisoformat(primera.strip())
    except (OSError, ValueError):
        return None


def _bajarPendientes(pendientes: list[str]) -> None:
    """Baja los términos de ``pendientes`` en orden, uno cada ``PAUSA_TRENDS`` segundos, y guarda cada uno
    apenas llega: si Google corta, lo bajado queda y la corrida siguiente sigue con el resto.

    Ante un bloqueo, o una falla de red que sigue después de los reintentos, corta: los que faltan
    quedan con la copia anterior. Un bloqueo anota en ``bloqueo.txt`` hasta cuándo no se le vuelve a pedir.
    """
    carpeta = CARPETA / "trends"
    bajados = 0
    termino = pendientes[0]
    with requests.Session() as sesion:
        sesion.headers.update(AGENTE)  # siempre el mismo agente: no se cambia ni se rota la identidad
        try:
            _pedirTrends(sesion, URL_TRENDS_INICIO, None)
            for i, termino in enumerate(pendientes):
                time.sleep(PAUSA_TRENDS if i else PAUSA_WIDGET_TRENDS)
                try:
                    serie = bajarTermino(sesion, termino)
                except (ValueError, KeyError, StopIteration) as error:
                    print(f"AVISO incertidumbre: Google Trends respondió algo inesperado para «{termino}» "
                          f"({error}); se usa la copia anterior")
                    continue
                ruta = _rutaTrends(termino)
                temporal = ruta.with_name("." + ruta.name + ".parcial")
                serie.to_csv(temporal)
                temporal.replace(ruta)
                bajados += 1
        except BloqueoTrends as error:
            hasta = dt.datetime.now() + max(dt.timedelta(hours=HORAS_PAUSA_TRENDS),
                                            dt.timedelta(seconds=error.espera or 0))
            (carpeta / "bloqueo.txt").write_text(f"{hasta:%Y-%m-%dT%H:%M}\t{termino}\t{error}\n", encoding="utf-8")
            print(f"AVISO incertidumbre: Google Trends bloqueó en «{termino}» ({error}). Se bajaron {bajados} de "
                  f"{len(pendientes)} términos; los demás quedan con la copia anterior y se vuelven a pedir desde "
                  f"el {hasta:%d/%m %H:%M}.")
            return
        except requests.RequestException as error:
            print(f"AVISO incertidumbre: falló Google Trends en «{termino}» ({error}). Se bajaron {bajados} de "
                  f"{len(pendientes)} términos; los demás quedan con la copia anterior hasta la próxima corrida")
            return
    (carpeta / "bloqueo.txt").unlink(missing_ok=True)


def googleTrends(refrescar: bool = True) -> pd.DataFrame:
    """Los doce términos: la caché de cada uno si es más nueva que ``DIAS_TRENDS`` días; los demás se bajan a
    ritmo bajo (``_bajarPendientes``), salvo durante la pausa que sigue a un bloqueo. Un CSV de
    ``trends_manual/`` reemplaza la copia de la API de su término si es más nuevo que ella."""
    carpeta = CARPETA / "trends"
    carpeta.mkdir(parents=True, exist_ok=True)
    ahora = dt.datetime.now()
    pendientes = [t for t in inc.TERMINOS_GT if not _rutaTrends(t).is_file() or ahora
                  - dt.datetime.fromtimestamp(_rutaTrends(t).stat().st_mtime) >= dt.timedelta(days=DIAS_TRENDS)]
    if refrescar and pendientes:
        pausa = _pausaTrends()
        if pausa is not None and ahora < pausa:
            print(f"AVISO incertidumbre: Google Trends bloqueó hace poco y no se le pide hasta el "
                  f"{pausa:%d/%m %H:%M}; {len(pendientes)} términos siguen con la copia anterior")
        else:
            _bajarPendientes(pendientes)
    columnas: dict[str, pd.Series] = {}
    sin_copia = []
    for termino in inc.TERMINOS_GT:
        ruta = _rutaTrends(termino)
        if not ruta.is_file():
            ruta = SEMILLA_TRENDS / _rutaTrends(termino).name
            sin_copia.append(termino)
        if ruta.is_file():
            columnas[termino] = pd.read_csv(ruta, index_col=0, parse_dates=True).iloc[:, 0]
    if sin_copia:
        print(f"AVISO incertidumbre: {len(sin_copia)} términos de Google Trends salen de la copia versionada "
              "(todavía no hay una descarga propia)")
    manual = CARPETA / "trends_manual"
    if manual.is_dir():
        for archivo in sorted(manual.glob("*.csv")):
            try:
                serie = leerCsvTrends(archivo.read_text(encoding="utf-8-sig"))
            except ValueError as error:
                print(f"AVISO incertidumbre: no se pudo leer {archivo.name} ({error})")
                continue
            if serie.name not in inc.TERMINOS_GT:
                print(f"AVISO incertidumbre: {archivo.name} trae «{serie.name}», que no es un término del índice")
                continue
            api = _rutaTrends(serie.name)
            if not api.is_file() or archivo.stat().st_mtime > api.stat().st_mtime:
                columnas[serie.name] = serie
    return pd.DataFrame(columnas)


# ----------------------------------------------------------------------------- armado

def cargarHistoria(ruta: Path = HISTORIA) -> dict[str, pd.Series]:
    """Los tramos congelados del Excel de los autores: IPC hasta 2016-12, MERVAL hasta 2026-06 y los
    niveles de Google Trends hasta 2025-12 (las filas de 2026 de su hoja «Mensual» están corridas)."""
    datos = json.loads(ruta.read_text(encoding="utf-8"))
    def serie(valores: dict[str, float]) -> pd.Series:
        return pd.Series(list(valores.values()), index=pd.to_datetime(list(valores)), dtype=float)
    terminos = pd.DataFrame({t: serie(v) for t, v in datos["google_trends_niveles"].items()})
    return {"ipc": serie(datos["ipc_variacion_mensual"]), "merval": serie(datos["merval_gk_varianza_media_mensual"]),
            "gt": terminos}


def _intentar(nombre: str, funcion: Callable[[], object]) -> object | None:
    """Corre ``funcion``; si falla, avisa y devuelve None (sus variables quedan vacías)."""
    try:
        return funcion()
    except Exception as error:  # una fuente caída no tumba al resto
        print(f"AVISO incertidumbre: sin datos de {nombre} ({type(error).__name__}: {error})")
        return None


def insumos(refrescar: bool = True) -> dict[str, object]:
    """Los insumos crudos de cada fuente (None si una fuente falló y no hay copia)."""
    hoy = dt.date.today()
    return {
        "a3500": _intentar("A3500", lambda: leerA3500(_bajar(URL_A3500, "com3500.xls", refrescar))),
        "baibar": _intentar("BAIBAR", lambda: leerSerieBcra(
            _bajar(URL_BAIBAR, "diar_cal.xls", refrescar), "BAIBAR", "calpri1")),
        "badlar": _intentar("BADLAR", lambda: leerSerieBcra(
            _bajar(URL_BADLAR, "diar_pas.xls", refrescar), "Totales_diarios", "tan329")),
        "blue": _intentar("dólar blue", lambda: leerBlue(_bajar(
            URL_AMBITO.format(ruta="dolar/informal", desde=DESDE_AMBITO, hasta=hoy), "blue.json", refrescar,
            referer=PAGINA_BLUE))),
        "embi": _intentar("riesgo país", lambda: leerRiesgoPais(_bajar(
            URL_AMBITO.format(ruta="riesgopais", desde=DESDE_AMBITO, hasta=hoy), "riesgo_pais.json", refrescar,
            referer=PAGINA_RIESGO))),
        "merval": _intentar("MERVAL", lambda: leerMervalAmbito(_bajar(
            URL_AMBITO.format(ruta="indice/.merv", desde=dt.date(2026, 6, 1), hasta=hoy), "merval.json",
            refrescar, referer=PAGINA_MERVAL))),
        "msci_merval": _intentar("MSCI MERVAL", lambda: historiaByma(refrescar)),
        "vix": _intentar("VIX", lambda: leerVix(_bajar(URL_FRED, "vixcls.csv", refrescar, params={"id": "VIXCLS"}))),
        "ipc": _intentar("IPC", lambda: leerIndiceIpc(_bajar(URL_IPC, "sh_ipc_divisiones.xls", refrescar))),
        "icc": _intentar("ICC", lambda: leerIcc(_bajarEnlazado(
            _enlace(URL_ICC, r'href="([^"]*download\.php\?fname=[^"]+\.xlsx?)"'), "icc.xls", refrescar))),
        "icg": _intentar("ICG", lambda: leerIcg(_bajarEnlazado(
            _enlace(URL_ICG, r'href="([^"]*download\.php\?fname=[^"]+\.xlsx?)"'), "icg.xls", refrescar))),
        "epu": _intentar("EPU", lambda: leerEpu(_bajarEpu(refrescar))),
        "gt": _intentar("Google Trends", lambda: googleTrends(refrescar)),
    }


def _bajarEpu(refrescar: bool) -> Path:
    try:
        return _bajarEnlazado(_enlace(URL_EPU, r'href="([^"]*EPU_LATAM[^"]*\.xlsx)"'), "epu_latam.xlsx", refrescar)
    except (requests.RequestException, ValueError):
        return _bajar(URL_EPU_RESPALDO, "epu_latam.xlsx", refrescar)


def calcular(datos: dict[str, object], historia: dict[str, pd.Series]) -> pd.DataFrame:
    """De los insumos a la tabla de x (sin red). Una variable sin insumo queda vacía."""
    x: dict[str, pd.Series] = {}
    embi = datos.get("embi")
    grilla = inc.grillaDiaria(embi) if embi is not None else None
    def con(*claves: str) -> bool:
        return all(datos.get(c) is not None for c in claves)
    if grilla is not None:
        x["embi"], x["embi_vol"] = inc.xEmbi(embi), inc.xVolEmbi(embi)
        if con("a3500"):
            x["a3500"] = inc.xVolA3500(datos["a3500"], grilla)
        if con("blue"):
            x["blue"] = inc.xVolBlue(datos["blue"], grilla)
        if con("blue", "a3500"):
            x["brecha"] = inc.xBrecha(datos["blue"], datos["a3500"], grilla)
        for clave in ("baibar", "badlar"):
            if con(clave):
                x[clave] = inc.xVolTasa(datos[clave], grilla)
        if con("vix"):
            x["vix"] = inc.xVix(datos["vix"], grilla)
    nuevo = []
    if con("merval"):
        nuevo.append(inc.depurarOhlc(datos["merval"][datos["merval"].index >= DESDE_MERVAL_NUEVO - pd.Timedelta(days=7)]))
    if con("msci_merval") and len(datos["msci_merval"]):
        corte = nuevo[0].index.max() if nuevo and len(nuevo[0]) else DESDE_MERVAL_NUEVO
        nuevo.append(datos["msci_merval"][datos["msci_merval"].index > corte])
    ohlc = pd.concat(nuevo).sort_index() if nuevo else pd.DataFrame(
        columns=["open", "high", "low", "close"], index=pd.DatetimeIndex([]), dtype=float)
    x["merval"] = inc.xMerval(historia["merval"], ohlc[ohlc.index >= DESDE_MERVAL_NUEVO])
    if con("ipc"):
        variacion = inc.empalmarIpc(historia["ipc"], inc.variacionMensual(datos["ipc"]))
        x["ipc"], x["ucsv"] = variacion, inc.xUcsv(variacion)
    for clave in ("icc", "icg"):
        if con(clave):
            x[clave] = inc.xConfianza(datos[clave])
    if con("epu"):
        x["epu"] = inc.xEpu(datos["epu"])
    nuevos = datos.get("gt")
    if nuevos is None:
        nuevos = pd.DataFrame()
    terminos = pd.DataFrame({
        t: inc.empalmarTrends(historia["gt"][t], nuevos[t]) if t in nuevos.columns else historia["gt"][t]
        for t in inc.TERMINOS_GT
    })
    x["gt"] = inc.xGoogleTrends(terminos)
    for termino, serie in terminos.items():
        x[f"termino:{termino}"] = serie
    tabla = pd.DataFrame({_columna(k): v for k, v in x.items()})
    tabla = tabla.reindex(columns=[*COLUMNAS.values(), *COLUMNAS_GT.values()])
    tabla.index = pd.DatetimeIndex(tabla.index).to_period("M").to_timestamp()
    return tabla.replace([np.inf, -np.inf], np.nan)


def _columna(clave: str) -> str:
    return COLUMNAS_GT[clave.split(":", 1)[1]] if clave.startswith("termino:") else COLUMNAS[clave]


def variables(desde: str = "2002-12", refrescar: bool = True, mes_en_curso: bool = False) -> pd.DataFrame:
    """Las quince variables (x, antes del z) y los doce términos de Google Trends, por mes.

    ``fecha`` es el primer día del mes; NaN donde no hay dato. El mes en curso no sale (sus promedios de
    las series diarias son parciales) salvo con ``mes_en_curso``. Con ``refrescar=False`` trabaja solo
    con la caché.
    """
    tabla = calcular(insumos(refrescar), cargarHistoria())
    if not mes_en_curso:
        tabla = tabla[tabla.index < pd.Timestamp(dt.date.today().replace(day=1))]
    tabla = tabla.loc[pd.Timestamp(desde):].dropna(how="all")
    return tabla.rename_axis("fecha").reset_index()


# Meses del Excel que no sirven para comparar: mayo y junio de 2026 están incompletos, y en 2026 la
# hoja «Mensual» tiene las filas corridas 10 columnas, lo que rompe el EPU (Z) de esos meses.
EXCLUIR_VALIDACION = {
    "*": ("2026-05", "2026-06"),
    "EPU (Z)": ("2026-01", "2026-02", "2026-03", "2026-04"),
}


def leerProcesadas(ruta: Path) -> pd.DataFrame:
    """La hoja «Variables Procesadas» del Excel de los autores (los z), una fila por mes."""
    datos = pd.read_excel(ruta, sheet_name="Variables Procesadas")
    datos.columns = [" ".join(str(c).split()) for c in datos.columns]
    datos = datos[datos["Fecha"].map(lambda v: isinstance(v, dt.datetime))].set_index("Fecha")
    datos.index = pd.DatetimeIndex(datos.index)
    datos.index = datos.index.to_period("M").to_timestamp()
    return datos[[c for c in COLUMNAS.values() if c in datos.columns]].apply(pd.to_numeric, errors="coerce")


def validar(tabla: pd.DataFrame, procesadas: pd.DataFrame) -> pd.DataFrame:
    """Por variable, la recta z_Excel = a + b·x en los meses en común: n, R², a, b y el máximo residuo."""
    x = tabla.set_index("fecha") if "fecha" in tabla.columns else tabla
    filas = []
    for columna in COLUMNAS.values():
        if columna not in procesadas.columns or columna not in x.columns:
            continue
        par = pd.concat([x[columna], procesadas[columna]], axis=1, keys=["x", "z"]).dropna()
        fuera = EXCLUIR_VALIDACION["*"] + EXCLUIR_VALIDACION.get(columna, ())
        par = par[~par.index.strftime("%Y-%m").isin(fuera)]
        if len(par) < 3:
            continue
        b, a = np.polyfit(par["x"], par["z"], 1)
        residuo = par["z"] - (a + b * par["x"])
        r2 = 1 - float((residuo ** 2).sum() / ((par["z"] - par["z"].mean()) ** 2).sum())
        filas.append({"variable": columna, "meses": len(par), "desde": f"{par.index.min():%Y-%m}",
                      "hasta": f"{par.index.max():%Y-%m}", "r2": r2, "a": a, "b": b,
                      "max_residuo": float(residuo.abs().max()),
                      "ultimo_mes": f"{x[columna].last_valid_index():%Y-%m}"})
    return pd.DataFrame(filas)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sin-red", action="store_true", help="usar solo la caché")
    parser.add_argument("--validar", type=Path, metavar="XLSX", help="comparar con «Variables Procesadas»")
    argumentos = parser.parse_args()
    resultado = variables(refrescar=not argumentos.sin_red)
    if argumentos.validar:
        print(validar(resultado, leerProcesadas(argumentos.validar)).to_string(index=False))
    else:
        print(resultado.tail(13).to_string())
