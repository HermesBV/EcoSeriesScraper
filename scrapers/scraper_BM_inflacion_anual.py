"""Inflación anual del IPC de los 13 países de los programas de estabilización (Banco Mundial).

Fondo de la línea de tiempo de «Programas de Estabilización» (IIEP): la variación porcentual del promedio
anual del índice de precios al consumidor, una serie por país.

* Fuente principal: Ha, Kose y Ohnsorge, *A Cross-Country Database of Inflation* (Banco Mundial),
  hoja ``hcpi_a`` («Headline Consumer Price Inflation», promedio anual), de 1970 al último año que trae.
* El WDI (``FP.CPI.TOTL.ZG``, origen FMI IFS) **sólo** completa los años fuera del rango de HKO de cada país:
  1960–1969 y, si HKO no lo trae todavía, el año más reciente.

* Nicaragua 1986–1994: la CEPAL (CEPALSTAT, indicador 365, IPC mensual de Managua; promedio anual): la serie del
  FMI que trae HKO está desfasada un año. 1981–1985 queda sin dato: el índice de la CEPAL de esos años tiene una o
  dos cifras significativas y HKO está desfasada. Si la CEPAL no responde y no hay copia, Nicaragua 1981–1994
  queda vacía (con un AVISO) y los otros países se publican igual.
* Un 0,0 exacto de HKO con dato del WDI ese año (Ecuador 1971–1973 y 1978, Bolivia 1971) es un faltante: se toma
  el WDI.

La columna ``Fuente: <país>`` dice de cuál salió cada año de cada país. Sin empalmes ni interpolación: un año sin dato en la
fuente que le toca queda vacío (Argentina no tiene 1960–1969 en el WDI, por ejemplo).

HKO es un xlsx de 5,6 MB que el Banco Mundial reemplaza en el lugar dos veces por año: se guarda en
``fuentes_BD/BM/Inflacion/`` y sólo se vuelve a pedir una vez por semana, con ``If-None-Match`` /
``If-Modified-Since``. Cada descarga va por bloques con un plazo total por reloj (``time.monotonic``): 120 s
para HKO y 60 s para el WDI y la CEPAL. Un servidor que manda de a un byte no la deja colgada: al pasarse
del plazo se corta. Lo bajado se valida antes de reemplazar la copia (HKO es un xlsx, el WDI y la CEPAL
son JSON). Si una descarga falla y hay copia, se usa la copia y se avisa. Los pedidos van con User-Agent
``SeriesScraper/1.0``.
"""

from __future__ import annotations

import io
import json
import time
import zipfile
from pathlib import Path
from typing import Callable

import pandas as pd
import requests

try:   # urllib3 2.x: read1 devuelve apenas llega algo (ver leer_con_plazo)
    from urllib3.response import BaseHTTPResponse as RespuestaUrllib3
except ImportError:   # urllib3 1.x: se lee con iter_content
    RespuestaUrllib3 = None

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
FUENTES: dict[str, str] = {
    "HKO": "Ha, Kose y Ohnsorge (Banco Mundial)", "WDI": "WDI (Banco Mundial)",
    "WDI_CERO": "WDI (Banco Mundial); Ha, Kose y Ohnsorge trae 0,0",
    "CEPAL": "CEPAL (CEPALSTAT, IPC de Managua, promedio anual)",
}
# Plazos totales por descarga, en segundos de reloj.
PLAZO_HKO: float = 120.0
PLAZO_JSON: float = 60.0
BLOQUE: int = 64 * 1024
URL_CEPAL: str = "https://api-cepalstat.cepal.org/cepalstat/api/v1/indicator/365/{}?lang=es&format=json&in=1"
ARCHIVOS_CEPAL: dict[str, str] = {"dimensions": "cepal_365_dimensions.json", "data": "cepal_365_data.json"}
NICARAGUA_CEPAL: range = range(1986, 1995)
# Años de Nicaragua que no se publican: el índice de la CEPAL no tiene precisión y HKO está desfasada.
NICARAGUA_SIN_DATO: range = range(1981, 1986)
MESES_CEPAL: dict[str, int] = {m: i for i, m in enumerate(
    ("Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre",
     "Diciembre"), 1)}
CIFRAS: int = 7   # cifras significativas: HKO viene en float32 y sin esto publica ruido (58.44589996337891)
# Advertencias que se publican con la serie del país (y que muestra SeriesMacro).
NOTAS: dict[str, str] = {
    "ARG": ("Argentina 2007–2013: IPC oficial del INDEC intervenido, que subestima la inflación. 2014–2015: Ha, Kose "
            "y Ohnsorge usan otra fuente."),
    "NIC": ("Nicaragua 1986–1994: CEPAL (IPC de Managua, promedio anual). 1981–1985 sin dato: el índice de la CEPAL de "
            "esos años no tiene precisión suficiente y la serie del FMI que usa Ha, Kose y Ohnsorge está desfasada un año."),
}


def url_wdi() -> str:
    return (f"https://api.worldbank.org/v2/country/{';'.join(PAISES)}/indicator/{INDICADOR_WDI}"
            "?format=json&per_page=20000")


def _meta(ruta: Path) -> dict:
    meta = ruta.with_suffix(ruta.suffix + ".meta.json")
    return json.loads(meta.read_text(encoding="utf-8")) if meta.is_file() else {}


def _guardar_meta(ruta: Path, datos: dict) -> None:
    ruta.with_suffix(ruta.suffix + ".meta.json").write_text(json.dumps(datos, indent=1), encoding="utf-8")


class PlazoVencido(requests.RequestException):
    """La descarga pasó su plazo total de reloj."""


def leer_con_plazo(respuesta: requests.Response, plazo: float, inicio: float | None = None) -> bytes:
    """El cuerpo de una respuesta pedida con ``stream=True``, por bloques, cortando si pasa ``plazo`` segundos."""
    inicio = time.monotonic() if inicio is None else inicio
    crudo = getattr(respuesta, "raw", None)
    if RespuestaUrllib3 is not None and isinstance(crudo, RespuestaUrllib3):
        # read1 devuelve apenas llega algo: un servidor que gotea de a un byte no deja de controlarse por reloj
        # (iter_content espera a llenar el bloque y el plazo no se revisaría nunca).
        def bloques():
            while True:
                bloque = crudo.read1(BLOQUE, decode_content=True)
                if not bloque:
                    return
                yield bloque
        fuente = bloques()
    else:
        fuente = respuesta.iter_content(chunk_size=BLOQUE)
    partes = []
    for bloque in fuente:
        if time.monotonic() - inicio > plazo:
            respuesta.close()
            raise PlazoVencido(f"la descarga pasó los {plazo:.0f} s")
        partes.append(bloque)
    if time.monotonic() - inicio > plazo:
        raise PlazoVencido(f"la descarga pasó los {plazo:.0f} s")
    return b"".join(partes)


def validar_xlsx(contenido: bytes) -> None:
    if not contenido.startswith(b"PK"):
        raise ValueError("no es un xlsx")
    with zipfile.ZipFile(io.BytesIO(contenido)) as libro:
        if "xl/workbook.xml" not in libro.namelist():
            raise ValueError("el zip no es un libro de Excel")


def validar_wdi(contenido: bytes) -> None:
    datos = json.loads(contenido)
    if not (isinstance(datos, list) and len(datos) == 2 and isinstance(datos[1], list)):
        raise ValueError("la respuesta del WDI no es [meta, registros]")


def validar_cepal(contenido: bytes) -> None:
    if "body" not in json.loads(contenido):
        raise ValueError("la respuesta de CEPALSTAT no trae «body»")


def bajar(url: str, ruta: Path, cada: float = 0.0, sesion: requests.Session | None = None,
          plazo: float = PLAZO_JSON, validar: Callable[[bytes], None] | None = None) -> tuple[Path, str]:
    """Baja ``url`` a ``ruta`` salvo que la copia tenga menos de ``cada`` segundos o el servidor diga 304.

    La descarga va por bloques con un plazo total de ``plazo`` segundos de reloj, y ``validar`` revisa lo
    bajado antes de reemplazar la copia. Devuelve la ruta y qué pasó: ``"bajado"``, ``"sin cambios"``,
    ``"reciente"`` o ``"copia: <error>"`` (la descarga falló, se pasó del plazo o no era válida, y se usa la
    copia). Sin copia, el error se propaga.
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
    inicio = time.monotonic()
    try:
        respuesta = sesion.get(url, headers=cabeceras, timeout=(20, 60), stream=True)
        if respuesta.status_code == 304 and ruta.is_file():
            respuesta.close()
            _guardar_meta(ruta, {**meta, "revisado": time.time()})
            return ruta, "sin cambios"
        respuesta.raise_for_status()
        contenido = leer_con_plazo(respuesta, plazo, inicio)
        if validar is not None:
            validar(contenido)
    except (requests.RequestException, ValueError, zipfile.BadZipFile) as error:
        if ruta.is_file():
            print(f"AVISO BM inflación: no se pudo bajar {url} ({error}); se usa la copia de {ruta.name}", flush=True)
            return ruta, f"copia: {error}"
        raise
    ruta.parent.mkdir(parents=True, exist_ok=True)
    temporal = ruta.with_suffix(ruta.suffix + ".tmp")
    temporal.write_bytes(contenido)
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


def leer_cepal(dimensiones: Path, datos: Path) -> dict[tuple[str, int], float]:
    """Inflación anual de Nicaragua de CEPALSTAT (indicador 365, IPC mensual de Managua): variación del promedio anual.

    Sólo años con los doce meses del año y del anterior. En los ochenta el índice viene con pocas cifras
    significativas (base 2006 = 100), así que esos promedios son aproximados.
    """
    cuerpo_dim = json.loads(dimensiones.read_text(encoding="utf-8"))["body"]
    nombres = {m["id"]: m["name"] for dim in cuerpo_dim["dimensions"] for m in dim["members"]}
    nicaragua = next(k for k, v in nombres.items() if v == "Nicaragua")
    indice: dict[tuple[int, int], float] = {}
    for fila in json.loads(datos.read_text(encoding="utf-8"))["body"]["data"]:
        if fila.get("dim_208") == nicaragua and fila.get("value") not in (None, ""):
            anio, mes = nombres.get(fila["dim_29117"]), MESES_CEPAL.get(nombres.get(fila["dim_515"], ""))
            if anio and mes:
                indice[(int(anio), mes)] = float(fila["value"])
    promedio = {a: sum(indice[(a, m)] for m in range(1, 13)) / 12
                for a in {a for a, _ in indice} if all((a, m) in indice for m in range(1, 13))}
    return {("NIC", a): 100 * (promedio[a] / promedio[a - 1] - 1) for a in promedio if a - 1 in promedio}


def combinar(hko: dict[tuple[str, int], float], rangos: dict[str, range],
             wdi: dict[tuple[str, int], float], cepal: dict[tuple[str, int], float] | None = None) -> pd.DataFrame:
    """Un año por fila; por país, su valor y su fuente. Sin rellenar.

    HKO dentro del rango de ese país y WDI fuera; la CEPAL para Nicaragua 1986–1994 (vacío si no está) y nada
    para Nicaragua 1981–1985; y el WDI donde HKO trae un 0,0 exacto y el WDI tiene dato (un faltante de HKO).
    """
    cepal = cepal or {}
    ultimo = max([anio for _, anio in wdi] + [rango.stop - 1 for rango in rangos.values()])
    filas = []
    for anio in range(INICIO, ultimo + 1):
        fila: dict[str, object] = {"fecha": pd.Timestamp(anio, 1, 1)}
        for iso3, nombre in PAISES.items():
            if iso3 == "NIC" and anio in NICARAGUA_SIN_DATO:
                fuente, valor = "CEPAL", None
            elif iso3 == "NIC" and anio in NICARAGUA_CEPAL:
                fuente, valor = "CEPAL", cepal.get((iso3, anio))
            elif anio in rangos.get(iso3, range(0)):
                fuente, valor = "HKO", hko.get((iso3, anio))
                if valor == 0.0 and (iso3, anio) in wdi:
                    fuente, valor = "WDI_CERO", wdi[(iso3, anio)]
            else:
                fuente, valor = "WDI", wdi.get((iso3, anio))
            fila[nombre] = None if valor is None else redondear(valor)
            fila[columna_fuente(nombre)] = None if valor is None else FUENTES[fuente]
        if any(fila[nombre] is not None for nombre in PAISES.values()):
            filas.append(fila)
    datos = pd.DataFrame(filas)
    for nombre in PAISES.values():
        datos[nombre] = pd.to_numeric(datos[nombre], errors="coerce")
    return datos.reindex(columns=["fecha", *PAISES.values(), *(columna_fuente(n) for n in PAISES.values())])


MESES_INGLES: dict[str, str] = {
    "January": "enero", "February": "febrero", "March": "marzo", "April": "abril", "May": "mayo", "June": "junio",
    "July": "julio", "August": "agosto", "September": "septiembre", "October": "octubre", "November": "noviembre",
    "December": "diciembre",
}


def version_en_castellano(version: str) -> str:
    """«April 2025» -> «abril de 2025»; lo que no reconoce queda igual."""
    partes = version.split()
    if len(partes) == 2 and partes[0] in MESES_INGLES:
        return f"{MESES_INGLES[partes[0]]} de {partes[1]}"
    return version


def filas_indice(datos: pd.DataFrame, version_hko: str = "") -> pd.DataFrame:
    version = f" (versión de {version_en_castellano(version_hko)})" if version_hko else ""
    comun = (
        f" Variación porcentual del promedio anual del IPC. De 1970 al último año que trae, Ha, Kose y Ohnsorge, "
        f"«A Cross-Country Database of Inflation»{version}, hoja hcpi_a; fuera de ese rango (1960–1969 y el año más "
        f"reciente), el WDI ({INDICADOR_WDI}); el WDI también donde HKO trae un 0,0 exacto y el WDI tiene dato. Sin "
        "empalmes: la columna «Fuente: <país>» dice de cuál sale cada año y un año sin dato queda vacío. Valores con 7 "
        "cifras significativas."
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
                       "Policy Research Working Paper 9737, Banco Mundial; World Development Indicators."
                       + (" CEPAL, CEPALSTAT (indicador 365)." if iso3 == "NIC" else "")),
            "Catálogo ID": "banco-mundial", "Dataset ID": "inflacion-anual-ipc",
            "Título dataset": "Inflación anual del IPC (programas de estabilización)", "Tema dataset": "Precios",
            "Responsable dataset": "Banco Mundial",
            "Fuente de valores": (f"Descarga de {URL_HKO} (página: {PAGINA_HKO}) y de la API del WDI"
                                  + ("; CEPALSTAT, indicador 365" if iso3 == "NIC" else "")),
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "VIGENTE",
            "Institución": "Banco Mundial", "Área": "Inflación anual", "Tema": "Precios",
        })
    return pd.DataFrame(filas)


def bajar_cepal(sesion: requests.Session | None = None) -> dict[tuple[str, int], float]:
    """Nicaragua de la CEPAL; si no responde y no hay copia, vacío con un AVISO (no frena a los otros países)."""
    try:
        rutas = {parte: bajar(URL_CEPAL.format(parte), CARPETA / archivo, UNA_SEMANA, sesion, PLAZO_JSON,
                              validar_cepal)[0] for parte, archivo in ARCHIVOS_CEPAL.items()}
        return leer_cepal(rutas["dimensions"], rutas["data"])
    except (requests.RequestException, ValueError, KeyError, StopIteration, OSError) as error:
        print(f"AVISO BM inflación: sin datos de la CEPAL ({error}); Nicaragua 1981–1994 queda sin dato", flush=True)
        return {}


def procesar() -> dict[str, object]:
    sesion = requests.Session()
    ruta_hko, estado_hko = bajar(URL_HKO, CARPETA / ARCHIVO_HKO, UNA_SEMANA, sesion, PLAZO_HKO, validar_xlsx)
    ruta_wdi, estado_wdi = bajar(url_wdi(), CARPETA / ARCHIVO_WDI, 0.0, sesion, PLAZO_JSON, validar_wdi)
    hko, rangos, version = leer_hko(ruta_hko)
    cepal = bajar_cepal(sesion)
    datos = combinar(hko, rangos, leer_wdi(ruta_wdi), cepal)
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
