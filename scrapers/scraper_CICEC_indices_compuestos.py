"""ICA-ARG e ILA-ARG: índices compuestos del ciclo económico argentino del CICEc.

El Centro de Investigación del Ciclo Económico (CICEc, Bolsas de Comercio de Rosario y Santa Fe)
publica cada mes, cerca de fin de mes y con el mes anterior, el Índice Compuesto Coincidente
(ICA-ARG) y el Índice Compuesto Líder (ILA-ARG) de Actividad Económica de Argentina, con el
método de Jorrat (2005): base 2004 = 100, desde enero de 1994.

De dónde sale cada cosa:

* La página https://cicec.ar/base-de-datos enlaza el Excel del mes, ``Data_ARG_AAAAMM.xlsx``,
  en una carpeta que cambia todos los meses (``base-datos-AAAA-MM``): el enlace se toma de la
  página, nunca fijo. De su hoja «CICEC» salen ocho series: por índice, el nivel, la tasa de
  cambio mensual (logarítmica) y la interanual (simple) —el Excel las trae como fracción aunque
  diga «%»: se guardan multiplicadas por 100— y el índice de difusión. La hoja «Indice» trae la próxima fecha de
  publicación, que lee ``tools/calendario/cicec.py``.
* La serie 0/1 de recesiones según el ICA-ARG no está en el Excel: sale del JSON que la página
  trae embebido para su gráfico (``const DATOS``). Si la página no la trae, queda la copia anterior.

Los últimos doce meses son provisorios y la estandarización se recalcula con cada año completo,
así que cada corrida reemplaza la historia entera.

Provisorio hasta que respondan los autores (decisión de Hermes, 14/12/2026): la cita (``CITA``,
al documento principal de 2026) y el inicio del ILA-ARG en 2004-01, como en el Excel (la página
lo muestra desde 1994-01). Los dos quedan dichos también en el índice.
"""

from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import requests

from scrapers.scraper_IED import guardar_datos_preservando_formato
from tools.generar_codificacion import cargar_indice, generar

RAIZ = Path(__file__).resolve().parents[1]
CARPETA = RAIZ / "fuentes_BD" / "CICEC" / "IndicesCompuestos"
COPIA_RECESIONES = CARPETA / "recesiones.json"
PAGINA = "https://cicec.ar/base-de-datos"
CABECERAS = {"User-Agent": "SeriesScraper/1.0"}
ARCHIVO = re.compile(r"""href=["']([^"']*Data_ARG_(\d{6})\.xlsx)["']""")
HOJA_FUENTE = "CICEC"
HOJA_BD = "CICEC Indices compuestos M"
CODIGO = "cicec"
INICIO = pd.Timestamp("1994-01-01")
# Provisorios (ver arriba).
INICIO_ILA = pd.Timestamp("2004-01-01")
CITA = ("CICEc (2026). Construcción de índices compuestos para el seguimiento del ciclo económico argentino. "
        "Centro de Investigación del Ciclo Económico, Bolsas de Comercio de Rosario y Santa Fe. "
        "Cita provisoria hasta que confirmen los autores.")
DOCUMENTO = ("https://cicec.ar/sites/default/files/2026-12/CICEc_Construcci%C3%B3n%20de%20%C3%ADndices%20"
             "compuestos%20para%20el%20seguimiento%20del%20ciclo%20econ%C3%B3mico%20argentino.pdf")
ORIGEN = "Centro de Investigación del Ciclo Económico (CICEc), Bolsas de Comercio de Rosario y Santa Fe"
NOTA_ILA = ("Se publica desde 2004-01, como en el Excel del CICEc (la página lo muestra desde 1994-01): "
            "inicio provisorio hasta que confirmen los autores.")

# Columna de la hoja «CICEC» (desde la A) -> (columna BD, rótulo que tiene que tener en la fila de títulos).
COLUMNAS = {
    2: ("ICA-ARG", "ICA-ARG"),
    3: ("ICA-ARG, var. % mensual", "Tasa de cambio mensual"),
    4: ("ICA-ARG, var. % interanual", "Tasa de cambio interanual"),
    5: ("Índice de difusión de series coincidentes", "Índice de difusíon de series coincidentes"),
    6: ("ILA-ARG", "ILA-ARG"),
    7: ("ILA-ARG, var. % mensual", "Tasa de cambio mensual"),
    8: ("ILA-ARG, var. % interanual", "Tasa de cambio interanual"),
    9: ("Índice de difusión de series líderes", "Índice de difusión de series líderes"),
}
TASAS = {"ICA-ARG, var. % mensual", "ICA-ARG, var. % interanual", "ILA-ARG, var. % mensual", "ILA-ARG, var. % interanual"}
RECESION = "Recesión según el ICA-ARG"

_ICA = "Índice Compuesto Coincidente de Actividad Económica de Argentina (ICA-ARG)"
_ILA = "Índice Compuesto Líder de Actividad Económica de Argentina (ILA-ARG)"
_DESC_ICA = ("Índice compuesto coincidente: promedio de las variaciones estandarizadas de diez series mensuales "
             "desestacionalizadas (empleo, ingreso disponible, producción industrial y ventas minoristas), con la "
             "amplitud y la tendencia de largo plazo del PIB. Fecha las expansiones y recesiones de la economía argentina.")
_DESC_ILA = ("Índice compuesto líder: promedio de las variaciones estandarizadas de doce series mensuales "
             "desestacionalizadas que anticipan el ciclo, con la amplitud y la tendencia del PIB. Busca anticipar los "
             "puntos de giro del ICA-ARG. ") + NOTA_ILA
_MENSUAL = ("Tasa de cambio mensual logarítmica, 100 × ln(índice / índice del mes anterior), como la publica el "
            "CICEc (difiere de la variación simple en menos de 0,03 puntos). ")
# Columna BD -> (ID, variable, título de la fuente, unidad, descripción).
SERIES = {
    "ICA-ARG": ("ica-arg-m", "ica-arg", _ICA, "Índice 2004=100", _DESC_ICA),
    "ICA-ARG, var. % mensual": ("ica-arg-var-m-m", "ica-arg-var-m", f"{_ICA}. Tasa de cambio mensual", "%",
                                _MENSUAL + _DESC_ICA),
    "ICA-ARG, var. % interanual": ("ica-arg-var-ia-m", "ica-arg-var-ia", f"{_ICA}. Tasa de cambio interanual", "%",
                                   "Variación porcentual respecto del mismo mes del año anterior. " + _DESC_ICA),
    "Índice de difusión de series coincidentes": (
        "ica-arg-difusion-m", "ica-arg-difusion", "Índice de difusión de series coincidentes (ICA-ARG)", "% de series",
        "Porcentaje de las diez series del ICA-ARG que aportaron positivamente al índice en los últimos seis meses."),
    "ILA-ARG": ("ila-arg-m", "ila-arg", _ILA, "Índice 2004=100", _DESC_ILA),
    "ILA-ARG, var. % mensual": ("ila-arg-var-m-m", "ila-arg-var-m", f"{_ILA}. Tasa de cambio mensual", "%",
                                _MENSUAL + _DESC_ILA),
    "ILA-ARG, var. % interanual": ("ila-arg-var-ia-m", "ila-arg-var-ia", f"{_ILA}. Tasa de cambio interanual", "%",
                                   "Variación porcentual respecto del mismo mes del año anterior. " + _DESC_ILA),
    "Índice de difusión de series líderes": (
        "ila-arg-difusion-m", "ila-arg-difusion", "Índice de difusión de series líderes (ILA-ARG)", "% de series",
        "Porcentaje de las doce series del ILA-ARG que aportaron positivamente al índice en los últimos seis meses. "
        + NOTA_ILA),
    RECESION: ("ica-arg-recesion-m", "ica-arg-recesion", "Recesiones según el ICA-ARG", "Indicador 0/1 (1 = recesión, 0 = expansión)",
               "Vale 1 en los meses de recesión y 0 en los de expansión, entre los puntos de giro del ICA-ARG fechados "
               "por el CICEc con el procedimiento de Bry y Boschan. Sale del gráfico de la página del CICEc."),
}


# --- La página: el enlace al Excel y el JSON del gráfico -------------------------

def enlace_excel(html: str, base: str = PAGINA) -> tuple[str, str]:
    """URL absoluta y AAAAMM del Excel más reciente que enlaza la página."""
    hallados = {(mes, urljoin(base, url)) for url, mes in ARCHIVO.findall(html)}
    if not hallados:
        raise ValueError("La página del CICEc no enlaza ningún Data_ARG_AAAAMM.xlsx")
    mes, url = max(hallados)
    return url, mes


def datos_embebidos(html: str) -> dict:
    """El objeto ``DATOS`` que la página usa para su gráfico (viene como JSON dentro del script)."""
    inicio = html.find("const DATOS = ")
    if inicio < 0:
        raise ValueError("La página del CICEc no trae el objeto DATOS")
    texto = html[inicio + len("const DATOS = "):]
    if texto.startswith('{\\"'):
        # Drupal lo entrega escapado dentro de una cadena: \" y \/.
        texto = texto.replace('\\"', '"').replace("\\/", "/")
    datos, _ = json.JSONDecoder().raw_decode(texto)
    return datos


def recesiones(datos: dict) -> pd.DataFrame:
    """La serie 0/1 de recesiones del ICA-ARG, con fecha a principio de mes."""
    ica = datos["indices"]["ICA"]
    fechas, valores = ica["fechas"], ica["recesion"]
    if len(fechas) != len(valores) or not fechas:
        raise ValueError("El JSON del CICEc trae fechas y recesiones de distinto largo")
    if set(valores) - {0, 1}:
        raise ValueError("La serie de recesiones del CICEc tiene valores distintos de 0 y 1")
    marco = pd.DataFrame({"fecha": pd.to_datetime(fechas, format="%Y-%m"), RECESION: [float(v) for v in valores]})
    if marco["fecha"].iloc[0] != INICIO or not marco["fecha"].is_monotonic_increasing:
        raise ValueError("La serie de recesiones del CICEc no empieza en 1994-01 o está desordenada")
    return marco


# --- El Excel --------------------------------------------------------------------

def fecha_decimal(valor: object) -> pd.Timestamp | None:
    """«2026.1» es octubre de 2026 y «2026.01» enero: año y mes en un número."""
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        return None
    anio = int(valor)
    mes = round((valor - anio) * 100)
    if not 1 <= mes <= 12 or not 1990 <= anio <= 2100:
        return None
    return pd.Timestamp(anio, mes, 1)


def _numero(valor: object) -> float | None:
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        return None   # «#N/A», vacío o texto
    return float(valor)


def leer_hoja(filas: list[tuple]) -> pd.DataFrame:
    """La hoja «CICEC» (filas como tuplas desde la columna A) como tabla mensual."""
    titulos = next((f for f in filas[:15] if len(f) > 9 and f[2] == "ICA-ARG" and f[6] == "ILA-ARG"), None)
    if titulos is None:
        raise ValueError("La hoja CICEC no tiene la fila de títulos ICA-ARG / ILA-ARG")
    for indice, (_, rotulo) in COLUMNAS.items():
        if " ".join(str(titulos[indice] or "").split()) != rotulo:
            raise ValueError(f"La hoja CICEC cambió: la columna {indice + 1} dice {titulos[indice]!r} y no {rotulo!r}")
    registros = []
    for fila in filas:
        fecha = fecha_decimal(fila[0]) if fila else None
        if fecha is None:
            continue
        valores = {columna: _numero(fila[indice]) for indice, (columna, _) in COLUMNAS.items()}
        if all(v is None for v in valores.values()):
            continue   # meses del año sin dato todavía (#N/A)
        registros.append({"fecha": fecha, **valores})
    tabla = pd.DataFrame(registros)
    if tabla.empty:
        raise ValueError("La hoja CICEC no trae datos")
    tabla = tabla.sort_values("fecha").drop_duplicates("fecha", keep="last").reset_index(drop=True)
    for columna in TASAS:
        tabla[columna] = tabla[columna] * 100
    return tabla


def validar(tabla: pd.DataFrame, hoy: date | None = None) -> None:
    """Controles antes de publicar: rango, nivel positivo y que la tasa mensual sea la del nivel."""
    hoy = pd.Timestamp(hoy or date.today())
    if tabla["fecha"].min() != INICIO:
        raise ValueError(f"El ICA-ARG no empieza en 1994-01 sino en {tabla['fecha'].min():%Y-%m}")
    if tabla["fecha"].max() > hoy:
        raise ValueError("La hoja CICEC trae meses futuros con dato")
    for indice in ("ICA-ARG", "ILA-ARG"):
        nivel = tabla.set_index("fecha")[indice].dropna()
        if nivel.empty or (nivel <= 0).any():
            raise ValueError(f"El {indice} viene vacío o con valores no positivos")
        tasa = tabla.set_index("fecha")[f"{indice}, var. % mensual"].dropna()
        # La tasa mensual del CICEc es logarítmica; la interanual, simple (comprobado contra el nivel).
        calculada = np.log(nivel / nivel.shift(1)).mul(100).reindex(tasa.index).dropna()
        if not calculada.empty and (calculada - tasa.reindex(calculada.index)).abs().max() > 1e-6:
            raise ValueError(f"La tasa mensual del {indice} no es la del nivel: las columnas de la hoja se corrieron")
    primer_ila = tabla.loc[tabla["ILA-ARG"].notna(), "fecha"].min()
    if primer_ila != INICIO_ILA:
        print(f"AVISO CICEC: el ILA-ARG empieza en {primer_ila:%Y-%m} y no en {INICIO_ILA:%Y-%m} "
              "(el inicio provisorio): revisar con los autores", flush=True)


# --- Descarga ----------------------------------------------------------------------

def bajar() -> tuple[Path, pd.DataFrame | None]:
    """El Excel del mes (si no está ya) y la serie de recesiones de la página (o su copia)."""
    CARPETA.mkdir(parents=True, exist_ok=True)
    respuesta = requests.get(PAGINA, headers=CABECERAS, timeout=(15, 60))
    respuesta.raise_for_status()
    html = respuesta.text
    url, mes = enlace_excel(html)
    ruta = CARPETA / f"Data_ARG_{mes}.xlsx"
    if not ruta.is_file():
        archivo = requests.get(url, headers=CABECERAS, timeout=(15, 120))
        archivo.raise_for_status()
        if not archivo.content.startswith(b"PK"):
            raise ValueError(f"{url} no devolvió un .xlsx")
        temporal = ruta.with_suffix(".descarga")
        temporal.write_bytes(archivo.content)
        temporal.replace(ruta)
    recesion = None
    try:
        recesion = recesiones(datos_embebidos(html))
        COPIA_RECESIONES.write_text(recesion.assign(fecha=recesion["fecha"].dt.strftime("%Y-%m"))
                                    .to_json(orient="records"), encoding="utf-8")
    except (ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"AVISO CICEC: no se pudo leer la serie de recesiones de la página ({error}); se usa la copia anterior",
              flush=True)
        recesion = copia_recesiones()
    return ruta, recesion


def copia_recesiones() -> pd.DataFrame | None:
    if not COPIA_RECESIONES.is_file():
        return None
    marco = pd.DataFrame(json.loads(COPIA_RECESIONES.read_text(encoding="utf-8")))
    marco["fecha"] = pd.to_datetime(marco["fecha"], format="%Y-%m")
    return marco


def ultimo_excel() -> Path:
    archivos = sorted(CARPETA.glob("Data_ARG_*.xlsx"))
    if not archivos:
        raise FileNotFoundError(f"No hay ningún Data_ARG_*.xlsx en {CARPETA}")
    return archivos[-1]


def leer_excel(ruta: Path) -> pd.DataFrame:
    from openpyxl import load_workbook
    libro = load_workbook(ruta, read_only=True, data_only=True)
    try:
        filas = [tuple(fila) + (None,) * 12 for fila in libro[HOJA_FUENTE].iter_rows(max_col=12, values_only=True)]
    finally:
        libro.close()
    return leer_hoja(filas)


# --- Índice ------------------------------------------------------------------------

def inventario(tabla: pd.DataFrame, archivo: str) -> pd.DataFrame:
    filas = []
    for columna, (identificador, variable, titulo, unidad, descripcion) in SERIES.items():
        if columna not in tabla:
            continue
        datos = tabla.loc[tabla[columna].notna(), "fecha"]
        filas.append({
            "ID": identificador, "Código fuente": CODIGO, "Nombre serie": titulo, "Variable": variable,
            "Unidad": unidad, "Valoración": "No aplica", "Descripción": descripcion, "Frecuencia": "M",
            "Pestaña BD": HOJA_BD, "Columna BD": columna,
            "Archivo origen": archivo if columna != RECESION else "cicec.ar/base-de-datos (gráfico)",
            "Hoja origen": HOJA_FUENTE if columna != RECESION else "DATOS.indices.ICA.recesion",
            "Origen": ORIGEN, "Fuente": CITA, "Catálogo ID": CODIGO, "Dataset ID": "indices-compuestos-ciclo",
            "Título dataset": "Índices compuestos del ciclo económico argentino (ICA-ARG e ILA-ARG)",
            "Tema dataset": "Ciclo económico", "Responsable dataset": "CICEc, Bolsas de Comercio de Rosario y Santa Fe",
            "Fuente de valores": "Excel del CICEc" if columna != RECESION else "JSON de la página del CICEc",
            "Fecha inicio": datos.min(), "Fecha fin": datos.max(), "Estado": "VIGENTE", "Institución": "CICEc",
        })
    return pd.DataFrame(filas)


def procesar(descargar: bool = True) -> dict[str, object]:
    if descargar:
        ruta, recesion = bajar()
    else:
        ruta, recesion = ultimo_excel(), copia_recesiones()
    tabla = leer_excel(ruta)
    validar(tabla)
    if recesion is not None:
        tabla = tabla.merge(recesion, on="fecha", how="left")
    else:
        print("AVISO CICEC: sin serie de recesiones (ni de la página ni copia)", flush=True)
    actual = cargar_indice()
    obsoletas = set(actual.loc[actual["Código fuente"].eq(CODIGO), "Pestaña BD"].dropna()) if not actual.empty else set()
    guardar_datos_preservando_formato(RAIZ / "BD.xlsx", {HOJA_BD: tabla}, {HOJA_BD: "M"}, obsoletas)
    generar(inventario(tabla, ruta.name))
    resumen = {"series": len(inventario(tabla, ruta.name)), "desde": f"{tabla['fecha'].min():%Y-%m}",
               "hasta": f"{tabla['fecha'].max():%Y-%m}", "archivo": ruta.name}
    print(f"CICEC índices compuestos terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar()


if __name__ == "__main__":
    ejecutar()
