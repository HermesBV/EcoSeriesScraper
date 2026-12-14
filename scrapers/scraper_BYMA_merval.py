"""Merval diario (apertura, cierre, máximo y mínimo) de BYMA Data, con el empalme S&P → MSCI.

El 19/10/2026 MSCI reemplazó a S&P Dow Jones Indices como administrador de los índices de BYMA: el
S&P Merval (última rueda el 16/10/2026) pasó a ser el MSCI MERVAL, que arranca en 100.000 puntos
(BYMA, «BYMA y MSCI lanzan nuevos índices que ofrecen acceso al mercado de acciones argentino»,
https://www.byma.com.ar/en/newsroom/byma-y-msci-lanzan-nuevos-indices-que-ofrecen-acceso-al-mercado-de-acciones-argentino).
El histórico diario que usa el gráfico de BYMA Data (símbolo ``MMSCI``) pega los dos sin empalmar.

Empalme: desde el 19/10/2026 los valores del MSCI MERVAL se multiplican por ``FACTOR_EMPALME`` (el
cierre del S&P Merval del 16/10/2026 sobre la base 100.000 del MSCI MERVAL), así la serie sigue en el
nivel del S&P Merval sin salto. La columna «Cierre publicado (sin empalmar)» guarda el valor de BYMA tal
cual. La variación diaria se calcula sobre el cierre empalmado.

BYMA Data sirve el histórico desde el 16/12/2024 (una ventana que puede correrse): cada corrida pide los
últimos días y conserva lo que la base ya tiene. Lo usa la hoja «Merval» del Excel de coyuntura.
"""

from __future__ import annotations

import json
import time
from datetime import date
from pathlib import Path

import pandas as pd
import requests

from scrapers.scraper_IED import guardar_datos_preservando_formato
from tools.generar_codificacion import cargar_indice, generar

RAIZ = Path(__file__).resolve().parents[1]
ARCHIVO_BD = RAIZ / "BD.xlsx"
URL_HISTORIA = ("https://open.bymadata.com.ar/vanoms-be-core/rest/api/bymadata/free/chart/"
                "index-historical-series/history")
PAGINA = "https://open.bymadata.com.ar/"
CABECERAS = {"User-Agent": "SeriesScraper/1.0"}
SIMBOLO = "MMSCI"
INICIO_BYMA = pd.Timestamp("2024-12-16")      # primer día que sirve BYMA Data
CAMBIO = pd.Timestamp("2026-10-19")           # primera rueda del MSCI MERVAL
CIERRE_SP_ULTIMO = 2_848_945.27               # cierre del S&P Merval del 16/10/2026 (BYMA Data)
BASE_MSCI = 100_000.0
FACTOR_EMPALME = CIERRE_SP_ULTIMO / BASE_MSCI
DIAS_POR_PEDIDO = 90                          # un pedido de muchos días da error
SOLAPAMIENTO = pd.Timedelta(days=10)
HOJA_BD = "BYMA Merval D"
CODIGO = "byma-merval"
ZONA = "America/Argentina/Buenos_Aires"

PRECIOS = {"open": "Apertura", "close": "Cierre", "high": "Máximo", "low": "Mínimo"}
VARIACION = "Cierre, var. % diaria"
PUBLICADO = "Cierre publicado (sin empalmar)"
_EMPALME = ("S&P Merval hasta el 16/10/2026 y MSCI MERVAL desde el 19/10/2026, que se multiplica por "
            f"{FACTOR_EMPALME:.7f} (cierre del S&P Merval del 16/10/2026 sobre la base 100.000 del MSCI MERVAL) "
            "para empalmarlo sin salto. Fuente: BYMA Data.")
# Columna BD -> (ID, variable, título de la fuente, unidad, descripción).
SERIES = {
    "Apertura": ("merval-apertura-d", "merval-apertura", "Merval. Apertura", "Índice (puntos)", "Apertura diaria. " + _EMPALME),
    "Cierre": ("merval-cierre-d", "merval-cierre", "Merval. Cierre", "Índice (puntos)", "Cierre diario. " + _EMPALME),
    "Máximo": ("merval-maximo-d", "merval-maximo", "Merval. Máximo", "Índice (puntos)", "Máximo diario. " + _EMPALME),
    "Mínimo": ("merval-minimo-d", "merval-minimo", "Merval. Mínimo", "Índice (puntos)", "Mínimo diario. " + _EMPALME),
    VARIACION: ("merval-cierre-var-d", "merval-cierre-var", "Merval. Variación diaria del cierre", "%",
                "Variación porcentual del cierre empalmado respecto de la rueda anterior. " + _EMPALME),
    PUBLICADO: ("merval-cierre-publicado-d", "merval-cierre-publicado", "Merval. Cierre publicado por BYMA, sin empalmar",
                "Índice (puntos)", "Cierre tal como lo publica BYMA Data: S&P Merval hasta el 16/10/2026 y MSCI "
                "MERVAL (base 100.000) desde el 19/10/2026, sin empalmar."),
}


def parsear(texto: str) -> pd.DataFrame:
    """Respuesta del gráfico de BYMA (listas t, o, h, l, c) → OHLC diario publicado, sin días inválidos."""
    datos = json.loads(texto)
    if datos.get("s") in ("no_data", "error"):
        return pd.DataFrame(columns=list(PRECIOS), index=pd.DatetimeIndex([], name="fecha"), dtype=float)
    if datos.get("s") != "ok":
        raise ValueError(f"BYMA respondió «{datos.get('s')}» al histórico")
    fechas = pd.to_datetime(datos["t"], unit="s", utc=True).tz_convert(ZONA).normalize().tz_localize(None)
    tabla = pd.DataFrame({"open": datos["o"], "high": datos["h"], "low": datos["l"], "close": datos["c"]},
                         index=pd.DatetimeIndex(fechas, name="fecha"), dtype=float)
    validos = (tabla > 0).all(axis=1) & (tabla["high"] >= tabla["low"])
    return tabla[validos].sort_index()


def bajar(desde: pd.Timestamp, hasta: pd.Timestamp) -> pd.DataFrame:
    partes = []
    inicio = pd.Timestamp(desde).tz_localize(ZONA)
    fin_total = pd.Timestamp(hasta).tz_localize(ZONA) + pd.Timedelta(days=1)
    while inicio < fin_total:
        fin = min(inicio + pd.Timedelta(days=DIAS_POR_PEDIDO), fin_total)
        respuesta = requests.get(URL_HISTORIA, params={"symbol": SIMBOLO, "resolution": "D",
                                 "from": int(inicio.timestamp()), "to": int(fin.timestamp())},
                                 headers=CABECERAS, timeout=(15, 60))
        respuesta.raise_for_status()
        partes.append(parsear(respuesta.text))
        inicio = fin
        time.sleep(1)
    tabla = pd.concat(partes) if partes else parsear('{"s": "no_data"}')
    return tabla[~tabla.index.duplicated(keep="last")].sort_index()


def empalmar(publicado: pd.DataFrame) -> pd.DataFrame:
    """OHLC publicado → columnas de la hoja: precios empalmados, variación diaria y cierre publicado."""
    factor = pd.Series(1.0, index=publicado.index)
    factor[publicado.index >= CAMBIO] = FACTOR_EMPALME
    salida = pd.DataFrame(index=publicado.index)
    for clave, columna in PRECIOS.items():
        salida[columna] = publicado[clave] * factor
    salida[VARIACION] = salida["Cierre"].pct_change() * 100
    salida[PUBLICADO] = publicado["close"]
    return salida


def validar(publicado: pd.DataFrame) -> None:
    """El empalme supone que el 16/10/2026 cerró en CIERRE_SP_ULTIMO y que el 19/10 abrió en la base."""
    if pd.Timestamp("2026-10-16") in publicado.index:
        cierre = publicado.loc[pd.Timestamp("2026-10-16"), "close"]
        if abs(cierre - CIERRE_SP_ULTIMO) > 0.01:
            raise ValueError(f"BYMA cambió el cierre del 16/10/2026 ({cierre}): revisar FACTOR_EMPALME")
    if CAMBIO in publicado.index and abs(publicado.loc[CAMBIO, "open"] - BASE_MSCI) > 0.01:
        raise ValueError("El MSCI MERVAL no abre en 100.000 el 19/10/2026: revisar el empalme")
    despues = publicado[publicado.index >= CAMBIO]
    if len(despues) and (despues["close"] > 1_000_000).any():
        raise ValueError("Después del 19/10/2026 hay cierres en el nivel del S&P Merval: BYMA empalmó la serie")


def publicado_anterior() -> pd.DataFrame:
    """Lo que la base ya tiene, en la forma de ``parsear`` (vacío si la hoja no existe)."""
    from tools import lote
    try:
        hoja = lote.leer_hoja(ARCHIVO_BD, HOJA_BD)
    except (KeyError, ValueError, FileNotFoundError):
        return parsear('{"s": "no_data"}')
    hoja = hoja.set_index(pd.to_datetime(hoja.iloc[:, 0]))
    factor = pd.Series(1.0, index=hoja.index)
    factor[hoja.index >= CAMBIO] = FACTOR_EMPALME
    return pd.DataFrame({clave: hoja[columna] / factor for clave, columna in PRECIOS.items()}).rename_axis("fecha")


def procesar(hoy: date | None = None) -> dict[str, object]:
    hoy = pd.Timestamp(hoy or date.today())
    anterior = publicado_anterior()
    desde = max(INICIO_BYMA, anterior.index.max() - SOLAPAMIENTO) if len(anterior) else INICIO_BYMA
    nuevo = bajar(desde, hoy)
    publicado = pd.concat([anterior[anterior.index < desde], nuevo]).sort_index()
    publicado = publicado[~publicado.index.duplicated(keep="last")]
    if publicado.empty:
        raise ValueError("BYMA Data no devolvió el histórico del Merval")
    validar(publicado)
    hoja = empalmar(publicado).reset_index()
    filas = []
    for columna, (identificador, variable, titulo, unidad, descripcion) in SERIES.items():
        datos = hoja.loc[hoja[columna].notna(), "fecha"]
        filas.append({
            "ID": identificador, "Código fuente": CODIGO, "Nombre serie": titulo, "Variable": variable,
            "Unidad": unidad, "Valoración": "No aplica", "Descripción": descripcion, "Frecuencia": "D",
            "Pestaña BD": HOJA_BD, "Columna BD": columna, "Archivo origen": "BYMA Data (gráfico, símbolo MMSCI)",
            "Hoja origen": SIMBOLO, "Origen": "Bolsas y Mercados Argentinos (BYMA)", "Fuente": PAGINA,
            "Catálogo ID": CODIGO, "Dataset ID": "merval", "Título dataset": "Merval (S&P Merval y MSCI MERVAL)",
            "Tema dataset": "Mercados financieros", "Responsable dataset": "Bolsas y Mercados Argentinos (BYMA)",
            "Fuente de valores": "API del gráfico de BYMA Data", "Fecha inicio": datos.min(), "Fecha fin": datos.max(),
            "Estado": "VIGENTE", "Institución": "BYMA",
        })
    actual = cargar_indice()
    obsoletas = set(actual.loc[actual["Código fuente"].eq(CODIGO), "Pestaña BD"].dropna()) if not actual.empty else set()
    guardar_datos_preservando_formato(ARCHIVO_BD, {HOJA_BD: hoja}, {HOJA_BD: "D"}, obsoletas)
    generar(pd.DataFrame(filas))
    resumen = {"series": len(filas), "desde": f"{hoja['fecha'].min():%Y-%m-%d}", "hasta": f"{hoja['fecha'].max():%Y-%m-%d}",
               "factor_empalme": round(FACTOR_EMPALME, 7)}
    print(f"BYMA Merval terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar()


if __name__ == "__main__":
    ejecutar()
