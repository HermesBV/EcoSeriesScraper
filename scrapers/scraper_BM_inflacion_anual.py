"""Inflación anual del IPC de los 13 países de los programas de estabilización (Banco Mundial).

Fondo de la línea de tiempo de «Inflaciones crónicas y programas de estabilización» (IIEP): la
variación porcentual del promedio anual del índice de precios al consumidor, una serie por país.

* Fuente principal: Ha, Kose y Ohnsorge, *A Cross-Country Database of Inflation* (Banco Mundial),
  hoja ``hcpi_a`` («Headline Consumer Price Inflation», promedio anual), de 1970 al último año que trae.
* El WDI (``FP.CPI.TOTL.ZG``, origen FMI IFS) **sólo** completa los años fuera del rango de HKO de cada país:
  1960–1969 y, si HKO no lo trae todavía, el año más reciente.

La columna ``Fuente: <país>`` dice de cuál salió cada año de cada país. Sin empalmes ni interpolación: un año sin dato en la
fuente que le toca queda vacío (Argentina no tiene 1960–1969 en el WDI, por ejemplo).

HKO es un xlsx de 5,6 MB que el Banco Mundial reemplaza en el lugar dos veces por año: se guarda en
``fuentes_BD/BM/Inflacion/`` y sólo se vuelve a pedir una vez por semana, con ``If-None-Match`` /
``If-Modified-Since``. Si una descarga falla y hay copia, se usa la copia y se avisa. Los pedidos van con
User-Agent ``SeriesScraper/1.0``.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pandas as pd
import requests

from scrapers.scraper_IED import SOLO_FECHAS_DE_LA_FUENTE, guardar_datos_preservando_formato
from tools.generar_codificacion import generar

ROOT: Path = Path(__file__).resolve().parents[1]
ARCHIVO_BD: Path = ROOT / "BD.xlsx"
CARPETA: Path = ROOT / "fuentes_BD" / "BM" / "Inflacion"
CODIGO: str = "bm-inflacion"
HOJA: str = "BM Inflacion anual A"
CABECERAS: dict[str, str] = {"User-Agent": "SeriesScraper/1.0"}
URL_HKO: str = ("https://thedocs.worldbank.org/en/doc/1ad246272dbbc437c74323719506aa0c-0350012021/original/"
                "Inflation-data.xlsx")
PAGINA_HKO: str = "https://www.worldbank.org/en/research/brief/inflation-database"
ARCHIVO_HKO: str = "Inflation-data.xlsx"
HOJA_HKO: str = "hcpi_a"
SERIE_HKO: str = "Headline Consumer Price Inflation"
INDICADOR_WDI: str = "FP.CPI.TOTL.ZG"
ARCHIVO_WDI: str = "wdi_FP.CPI.TOTL.ZG.json"
INICIO: int = 1960
UNA_SEMANA: float = 7 * 24 * 3600
# ISO3 -> nombre de la columna, en el orden de la Tabla 1 del artículo.
PAISES: dict[str, str] = {
    "ARG": "Argentina", "BOL": "Bolivia", "BRA": "Brasil", "CHL": "Chile", "CRI": "Costa Rica",
    "ECU": "Ecuador", "GTM": "Guatemala", "MEX": "México", "NIC": "Nicaragua", "PER": "Perú",
    "DOM": "República Dominicana", "URY": "Uruguay", "VEN": "Venezuela",
}
FUENTES: dict[str, str] = {"HKO": "Ha, Kose y Ohnsorge (Banco Mundial)", "WDI": "WDI (Banco Mundial)"}
CIFRAS: int = 7   # cifras significativas: HKO viene en float32 y sin esto publica ruido (58.44589996337891)
# Advertencias que se publican con la serie del país (y que muestra SeriesMacro).
NOTAS: dict[str, str] = {
    "ARG": ("Argentina 2007–2013: IPC oficial del INDEC intervenido, que subestima la inflación. 2014–2015: Ha, Kose "
            "y Ohnsorge traen valores de otra fuente, no documentada."),
    "NIC": ("Nicaragua 1985–1991: la serie del FMI (vía Ha, Kose y Ohnsorge) parece corrida un año; la CEPAL ubica el "
            "pico de la hiperinflación en 1988 (≈14.450 %) y no en 1987, y da ≈2.945 % para 1991."),
}


def url_wdi() -> str:
    return (f"https://api.worldbank.org/v2/country/{';'.join(PAISES)}/indicator/{INDICADOR_WDI}"
            "?format=json&per_page=20000")


def _meta(ruta: Path) -> dict:
    meta = ruta.with_suffix(ruta.suffix + ".meta.json")
    return json.loads(meta.read_text(encoding="utf-8")) if meta.is_file() else {}


def _guardar_meta(ruta: Path, datos: dict) -> None:
    ruta.with_suffix(ruta.suffix + ".meta.json").write_text(json.dumps(datos, indent=1), encoding="utf-8")


def bajar(url: str, ruta: Path, cada: float = 0.0, sesion: requests.Session | None = None) -> tuple[Path, str]:
    """Baja ``url`` a ``ruta`` salvo que la copia tenga menos de ``cada`` segundos o el servidor diga 304.

    Devuelve la ruta y qué pasó: ``"bajado"``, ``"sin cambios"``, ``"reciente"`` o ``"copia: <error>"``
    (la descarga falló y se usa la copia). Sin copia, un error de red se propaga.
    """
    sesion = sesion or requests.Session()
    meta = _meta(ruta)
    if ruta.is_file() and cada and time.time() - meta.get("revisado", 0) < cada:
        return ruta, "reciente"
    cabeceras = dict(CABECERAS)
    if ruta.is_file():
        if meta.get("etag"):
            cabeceras["If-None-Match"] = meta["etag"]
        if meta.get("last_modified"):
            cabeceras["If-Modified-Since"] = meta["last_modified"]
    try:
        respuesta = sesion.get(url, headers=cabeceras, timeout=300)
        if respuesta.status_code == 304 and ruta.is_file():
            _guardar_meta(ruta, {**meta, "revisado": time.time()})
            return ruta, "sin cambios"
        respuesta.raise_for_status()
    except requests.RequestException as error:
        if ruta.is_file():
            print(f"Aviso: no se pudo bajar {url} ({error}); se usa la copia de {ruta.name}", flush=True)
            return ruta, f"copia: {error}"
        raise
    ruta.parent.mkdir(parents=True, exist_ok=True)
    temporal = ruta.with_suffix(ruta.suffix + ".tmp")
    temporal.write_bytes(respuesta.content)
    temporal.replace(ruta)
    _guardar_meta(ruta, {"revisado": time.time(), "etag": respuesta.headers.get("ETag", ""),
                         "last_modified": respuesta.headers.get("Last-Modified", "")})
    return ruta, "bajado"


def columna_fuente(nombre: str) -> str:
    return f"Fuente: {nombre}"


def redondear(valor: float) -> float:
    return float(f"{valor:.{CIFRAS}g}")


def leer_hko(ruta: Path) -> tuple[dict[tuple[str, int], float], dict[str, range], str]:
    """Valores de ``hcpi_a`` de los 13 países, el rango de años con dato de cada país y la versión de ``Intro``."""
    from openpyxl import load_workbook
    libro = load_workbook(ruta, read_only=True, data_only=True)
    try:
        version = ""
        if "Intro" in libro.sheetnames:
            for fila in libro["Intro"].iter_rows(max_row=40, values_only=True):
                texto = " ".join(str(c) for c in fila if c is not None)
                if texto.startswith("Version"):
                    version = texto.split(":", 1)[-1].strip()
        filas = libro[HOJA_HKO].iter_rows(values_only=True)
        encabezado = next(filas)
        valores: dict[tuple[str, int], float] = {}
        for fila in filas:
            if fila[0] not in PAISES:
                continue
            if str(fila[4]).strip() != SERIE_HKO:
                raise ValueError(f"{HOJA_HKO}: la fila de {fila[0]} no es «{SERIE_HKO}»: {fila[4]!r}")
            for anio, valor in zip(encabezado[5:], fila[5:]):
                if isinstance(anio, int) and isinstance(valor, (int, float)):
                    valores[(fila[0], anio)] = float(valor)
    finally:
        libro.close()
    faltan = set(PAISES) - {pais for pais, _ in valores}
    if faltan:
        raise ValueError(f"{HOJA_HKO} no trae a {sorted(faltan)}")
    rangos = {}
    for iso3 in PAISES:
        anios = [anio for pais, anio in valores if pais == iso3]
        rangos[iso3] = range(min(anios), max(anios) + 1)
    return valores, rangos, version


def leer_wdi(ruta: Path) -> dict[tuple[str, int], float]:
    meta, registros = json.loads(ruta.read_text(encoding="utf-8"))
    if meta.get("pages", 1) != 1:
        raise ValueError("La respuesta del WDI vino en más de una página")
    return {(r["countryiso3code"], int(r["date"])): float(r["value"])
            for r in registros or [] if r.get("value") is not None and r.get("countryiso3code") in PAISES}


def combinar(hko: dict[tuple[str, int], float], rangos: dict[str, range],
             wdi: dict[tuple[str, int], float]) -> pd.DataFrame:
    """Un año por fila; por país, su valor y su fuente: HKO dentro del rango de ese país, WDI fuera. Sin rellenar."""
    ultimo = max([anio for _, anio in wdi] + [rango.stop - 1 for rango in rangos.values()])
    filas = []
    for anio in range(INICIO, ultimo + 1):
        fila: dict[str, object] = {"fecha": pd.Timestamp(anio, 1, 1)}
        for iso3, nombre in PAISES.items():
            fuente = "HKO" if anio in rangos.get(iso3, range(0)) else "WDI"
            valor = (hko if fuente == "HKO" else wdi).get((iso3, anio))
            fila[nombre] = None if valor is None else redondear(valor)
            fila[columna_fuente(nombre)] = None if valor is None else FUENTES[fuente]
        if any(fila[nombre] is not None for nombre in PAISES.values()):
            filas.append(fila)
    datos = pd.DataFrame(filas)
    for nombre in PAISES.values():
        datos[nombre] = pd.to_numeric(datos[nombre], errors="coerce")
    return datos.reindex(columns=["fecha", *PAISES.values(), *(columna_fuente(n) for n in PAISES.values())])


def filas_indice(datos: pd.DataFrame, version_hko: str = "") -> pd.DataFrame:
    version = f" (versión de {version_hko})" if version_hko else ""
    comun = (
        f" Variación porcentual del promedio anual del IPC. De 1970 al último año que trae, Ha, Kose y Ohnsorge, "
        f"«A Cross-Country Database of Inflation»{version}, hoja hcpi_a; fuera de ese rango (1960–1969 y el año más "
        f"reciente), el WDI ({INDICADOR_WDI}). Sin empalmes: la columna «Fuente: <país>» dice de cuál sale cada año y un "
        "año sin dato queda vacío. Valores con 7 cifras significativas."
    )
    filas = []
    for iso3, nombre in PAISES.items():
        valores = datos[["fecha", nombre]].dropna()
        nota = f" {NOTAS[iso3]}" if iso3 in NOTAS else ""
        filas.append({
            "ID": f"inflacion-ipc-{iso3.lower()}-a", "Código fuente": CODIGO,
            "Nombre serie": f"Inflación anual del IPC · {nombre}", "Variable": f"inflacion_ipc_{iso3.lower()}",
            "Unidad": "%", "Valoración": "No aplica", "Descripción": f"Inflación anual de {nombre}.{nota}{comun}",
            "Frecuencia": "A", "Pestaña BD": HOJA, "Columna BD": nombre, "Archivo origen": ARCHIVO_HKO,
            "Hoja origen": HOJA_HKO, "Origen": "Banco Mundial",
            "Fuente": ("Ha, J., Kose, M. A. y Ohnsorge, F. (2023). «One-Stop Source: A Global Database of Inflation». "
                       "Policy Research Working Paper 9737, Banco Mundial; World Development Indicators."),
            "Catálogo ID": "banco-mundial", "Dataset ID": "inflacion-anual-ipc",
            "Título dataset": "Inflación anual del IPC (programas de estabilización)", "Tema dataset": "Precios",
            "Responsable dataset": "Banco Mundial",
            "Fuente de valores": f"Descarga de {URL_HKO} (página: {PAGINA_HKO}) y de la API del WDI",
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "VIGENTE",
            "Institución": "Banco Mundial", "Área": "Inflación anual", "Tema": "Precios",
        })
    return pd.DataFrame(filas)


def procesar() -> dict[str, object]:
    sesion = requests.Session()
    ruta_hko, estado_hko = bajar(URL_HKO, CARPETA / ARCHIVO_HKO, UNA_SEMANA, sesion)
    ruta_wdi, estado_wdi = bajar(url_wdi(), CARPETA / ARCHIVO_WDI, 0.0, sesion)
    hko, rangos, version = leer_hko(ruta_hko)
    datos = combinar(hko, rangos, leer_wdi(ruta_wdi))
    datos.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    guardar_datos_preservando_formato(ARCHIVO_BD, {HOJA: datos}, {HOJA: "A"}, {HOJA})
    generar(filas_indice(datos, version))
    resumen = {"anios": len(datos), "desde": datos["fecha"].min().year, "hasta": datos["fecha"].max().year,
               "hko": f"{min(r.start for r in rangos.values())}-{max(r.stop for r in rangos.values()) - 1} "
                      f"({version or 'sin versión'}, {estado_hko})", "wdi": estado_wdi}
    print(f"BM inflación anual terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar()


if __name__ == "__main__":
    ejecutar()
