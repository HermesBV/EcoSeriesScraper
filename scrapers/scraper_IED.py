"""Descarga y procesa las series del Informe Económico al Día (IED)."""

from __future__ import annotations

import re
import ssl
import time
import warnings
from datetime import datetime
from pathlib import Path
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile

import certifi
import numpy as np
import pandas as pd
import requests
from openpyxl import load_workbook
from requests.adapters import HTTPAdapter
from tqdm import tqdm
from urllib3.util.retry import Retry

from scrapers.ied_inventory import discover_and_extract, load_existing_catalog


RAIZ_PROYECTO = Path(__file__).resolve().parents[1]
CARPETA_FUENTE = RAIZ_PROYECTO / "fuentes_BD" / "MECON" / "IED"
CARPETA_LOGS = RAIZ_PROYECTO / "logs"
ARCHIVO_BD = RAIZ_PROYECTO / "BD.xlsx"
HOJAS_ADMINISTRATIVAS = {
    "Referencias", "Introduccion_Codigos", "Referencia_Codigos",
    "Mapa_Tematico", "Parentesco_Codigos", "Codificacion",
}
HOJAS_AJENAS_IED = {"Comunicaciones BCRA"}

EXCEL_URLS = {
    "empleo_ingresos.xlsx": "https://www.economia.gob.ar/download/infoeco/apendice3a.xlsx",
    "sector_externo.xlsx": "https://www.economia.gob.ar/download/infoeco/apendice5.xlsx",
    "internacional.xlsx": "https://www.economia.gob.ar/download/infoeco/internacional_ied.xlsx",
    "dinero_bancos.xlsx": "https://www.economia.gob.ar/download/infoeco/apendice8.xlsx",
    "precios.xlsx": "https://www.economia.gob.ar/download/infoeco/apendice4.xlsx",
    "finanzas.xlsx": "https://www.economia.gob.ar/download/infoeco/apendice-financiero.xlsx",
    "finanzas_publicas.xlsx": "https://www.economia.gob.ar/download/infoeco/apendice6.xlsx",
    "actividad.xlsx": "https://www.economia.gob.ar/download/infoeco/actividad_ied.xlsx",
}

MAPEO_ORIGEN_ARCHIVO = {
    "Empleo e Ingresos: Apendice3A": "empleo_ingresos.xlsx",
    "Actividad: Actividad_IED": "actividad.xlsx",
    "Contexto Internacional": "internacional.xlsx",
    "Precios: Apendice4": "precios.xlsx",
    "Finanzas: Apendice-Financiero": "finanzas.xlsx",
    "Finanzas Públicas: Apendice6": "finanzas_publicas.xlsx",
    "Sector Externo: Apendice5": "sector_externo.xlsx",
    "Dinero y Bancos: Apendice8": "dinero_bancos.xlsx",
}

MESES = {
    "ene": "Jan", "enero": "Jan", "feb": "Feb", "febrero": "Feb",
    "mar": "Mar", "marzo": "Mar", "abr": "Apr", "abril": "Apr",
    "may": "May", "mayo": "May", "jun": "Jun", "junio": "Jun",
    "jul": "Jul", "julio": "Jul", "ago": "Aug", "agosto": "Aug",
    "sep": "Sep", "sept": "Sep", "septiembre": "Sep",
    "oct": "Oct", "octubre": "Oct", "nov": "Nov", "noviembre": "Nov",
    "dic": "Dec", "diciembre": "Dec",
}


def escribir_log(id_serie: str, estado: str, mensaje: str = "") -> None:
    CARPETA_LOGS.mkdir(parents=True, exist_ok=True)
    ahora = datetime.now()
    log_file = CARPETA_LOGS / f"log_{ahora:%Y%m%d}.txt"
    mensaje = mensaje.replace("\n", " || ")
    partes = [f"{ahora:%Y%m%d_%H%M%S}", id_serie, estado]
    if mensaje:
        partes.append(mensaje)
    with log_file.open("a", encoding="utf-8") as archivo:
        archivo.write("|".join(partes) + "\n")


def limpiar_nombres_definidos(ruta_archivo: Path) -> None:
    """Elimina rangos con nombre defectuosos de algunos libros del IED.

    Se quita ``<definedNames>`` de ``xl/workbook.xml`` dentro del zip, sin abrir el
    libro: cargarlo con openpyxl para esto pedía más memoria que la del servidor.
    """
    temporal = ruta_archivo.with_name(f".{ruta_archivo.name}.limpio")
    try:
        cambios = 0
        with ZipFile(ruta_archivo) as origen, ZipFile(temporal, "w", ZIP_DEFLATED) as destino:
            for parte in origen.infolist():
                datos = origen.read(parte.filename)
                if parte.filename == "xl/workbook.xml":
                    datos, cambios = re.subn(rb"<definedNames>.*?</definedNames>|<definedNames\s*/>", b"", datos, flags=re.S)
                destino.writestr(parte, datos)
        if cambios:
            temporal.replace(ruta_archivo)
    except Exception as exc:
        escribir_log("SISTEMA", "ADVERTENCIA_LIMPIEZA", f"{ruta_archivo.name}: {exc}")
    finally:
        temporal.unlink(missing_ok=True)


def _excel_valido(ruta: Path) -> bool:
    """Comprueba que una descarga o copia local sea un libro Excel legible."""
    if not ruta.is_file() or ruta.stat().st_size == 0:
        return False
    try:
        with ZipFile(ruta) as archivo:
            nombres = set(archivo.namelist())
            if "[Content_Types].xml" not in nombres or "xl/workbook.xml" not in nombres:
                return False
            with archivo.open("xl/workbook.xml") as libro:
                return bool(libro.read(1))
    except (BadZipFile, OSError, KeyError):
        return False


class _AdaptadorSSL(HTTPAdapter):
    """Adaptador que incorpora el almacén de certificados del sistema."""

    def __init__(self, contexto_ssl: ssl.SSLContext, **opciones: object) -> None:
        self.contexto_ssl = contexto_ssl
        super().__init__(**opciones)

    def init_poolmanager(self, *args: object, **opciones: object) -> None:
        opciones["ssl_context"] = self.contexto_ssl
        super().init_poolmanager(*args, **opciones)


def _crear_sesion_descarga() -> requests.Session:
    """Crea una sesión robusta usando también los certificados del sistema."""
    contexto_ssl = ssl.create_default_context()
    contexto_ssl.load_verify_locations(cafile=certifi.where())
    reintentos = Retry(
        total=None,
        connect=3,
        read=3,
        status=3,
        other=0,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
    )
    sesion = requests.Session()
    # Ignora HTTP(S)_PROXY del entorno: puede apuntar a un proxy local
    # inexistente aunque los enlaces funcionen desde el navegador.
    sesion.trust_env = False
    sesion.headers.update({"User-Agent": "EcoSeriesScraper/1.0 (datos públicos MECON)"})
    sesion.mount(
        "https://",
        _AdaptadorSSL(contexto_ssl, max_retries=reintentos),
    )
    return sesion


def descargar_excels() -> dict[str, Path]:
    """Descarga cada libro de forma atómica para no destruir una copia válida."""
    CARPETA_FUENTE.mkdir(parents=True, exist_ok=True)
    descargados: dict[str, Path] = {}
    with _crear_sesion_descarga() as sesion:
        for nombre, url in tqdm(EXCEL_URLS.items(), desc="Descargando IED"):
            destino = CARPETA_FUENTE / nombre
            temporal = destino.with_name(f"{destino.stem}.descarga.xlsx")
            try:
                try:
                    respuesta = sesion.get(url, stream=True, timeout=(15, 120))
                except requests.exceptions.SSLError:
                    # El servidor de Economia entrega una cadena que algunas
                    # instalaciones no pueden validar. Reintentamos solo este
                    # caso para no dejar de actualizar los libros diarios.
                    # La descarga sigue siendo HTTPS y el Excel se valida
                    # antes de reemplazar la copia local.
                    print(f"\nAdvertencia: certificado no verificable para {nombre}; se reintenta por HTTPS.")
                    with requests.Session() as sesion_sin_verificacion:
                        sesion_sin_verificacion.trust_env = False
                        sesion_sin_verificacion.headers.update(sesion.headers)
                        with warnings.catch_warnings():
                            warnings.simplefilter("ignore")
                            respuesta = sesion_sin_verificacion.get(
                                url, stream=True, timeout=(15, 120), verify=False
                            )
                        _guardar_descarga(respuesta, temporal)
                else:
                    _guardar_descarga(respuesta, temporal)
                if not _excel_valido(temporal):
                    raise ValueError("la respuesta descargada no es un archivo Excel válido")
                temporal.replace(destino)
                limpiar_nombres_definidos(destino)
                descargados[nombre] = destino
            except Exception as exc:
                temporal.unlink(missing_ok=True)
                if _excel_valido(destino):
                    descargados[nombre] = destino
                    escribir_log("SISTEMA", "COPIA_LOCAL", f"{nombre}: {exc}")
                    print(f"\nNo se pudo actualizar {nombre}; se usa la copia local válida: {exc}")
                else:
                    escribir_log("SISTEMA", "ERROR_DESCARGA", f"{nombre}: {exc}")
                    print(f"\nNo se pudo descargar {nombre} y no hay copia local válida: {exc}")
    return descargados


def _guardar_descarga(respuesta: requests.Response, temporal: Path) -> None:
    """Escribe y cierra una respuesta HTTP, aun cuando falle la transferencia."""
    with respuesta:
        respuesta.raise_for_status()
        with temporal.open("wb") as archivo:
            for bloque in respuesta.iter_content(chunk_size=64 * 1024):
                if bloque:
                    archivo.write(bloque)


# Trimestre en números romanos y año: «I 14», «III-2014», y también pegado («II14»), que el
# Ministerio usa en varias hojas. Sin aceptar la forma pegada, el bloque trimestral se cortaba en
# la primera fila escrita así y la serie quedaba con un solo dato.
_TRIMESTRE = re.compile(r"(I|II|III|IV)[\s.-]*(\d{2}|\d{4})\s*\*{0,2}", re.I)
# Dentro de un bloque trimestral ya abierto, el año puede ir sólo en el primer trimestre («I 04», «II»,
# «III», «IV», «I 05»…: EMAE base 2004, cuadros 1.4.1 y 1.4.2). Sin esto el bloque se cortaba en «II».
_TRIMESTRE_SIN_ANIO = re.compile(r"(I|II|III|IV)\s*\*{0,2}", re.I)
_NUMERO_TRIMESTRE = {"I": 1, "II": 2, "III": 3, "IV": 4}


# ID del índice de tiempo de una tabla: «98.2_IT_102_0_13», «63.2_INDICE_TIEMPO_…», «59.3_ICE_TIEMPO_…».
_INDICE_TIEMPO = re.compile(r"\d+\.\d+_(?:IT_|\w*TIEM)", re.I)


def parse_fecha_manual(valor: object) -> pd.Timestamp | pd.NaT:
    if pd.isna(valor):
        return pd.NaT
    if isinstance(valor, (pd.Timestamp, datetime, np.datetime64)):
        fecha = pd.Timestamp(valor)
        return fecha if 1800 <= fecha.year <= datetime.now().year + 2 else pd.NaT

    texto = str(valor).strip()
    if not texto:
        return pd.NaT
    if re.fullmatch(r"\d{4}(?:\.0)?", texto):
        anio = int(float(texto))
        return pd.Timestamp(anio, 12, 31) if 1800 <= anio <= datetime.now().year + 2 else pd.NaT

    trimestre = _TRIMESTRE.fullmatch(texto)
    if trimestre:
        numero = {"I": 1, "II": 2, "III": 3, "IV": 4}[trimestre.group(1).upper()]
        texto_anio = trimestre.group(2)
        anio = int(texto_anio)
        if len(texto_anio) == 2:
            anio += 2000 if anio < 50 else 1900
        if not 1800 <= anio <= datetime.now().year + 2:
            return pd.NaT
        return pd.Period(year=anio, quarter=numero, freq="Q").end_time.normalize()

    mes_convertido = False
    for espanol in sorted(MESES, key=len, reverse=True):
        ingles = MESES[espanol]
        if texto.lower().startswith(espanol):
            texto = re.sub(rf"^{re.escape(espanol)}", ingles, texto, flags=re.I)
            mes_convertido = True
            break
    if mes_convertido:
        for formato in ("%b-%y", "%b %y", "%b.%y", "%b-%Y", "%b %Y", "%b.%Y"):
            try:
                return pd.to_datetime(texto, format=formato)
            except ValueError:
                continue
    try:
        fecha = pd.to_datetime(texto, format="mixed", dayfirst=True, errors="raise")
        return fecha if 1800 <= fecha.year <= datetime.now().year + 2 else pd.NaT
    except (TypeError, ValueError):
        return pd.NaT


def frecuencia_de_pestana(nombre: str) -> str:
    coincidencia = re.search(r"(?:^|\s)([ASTMD])$", nombre.strip(), re.I)
    return coincidencia.group(1).upper() if coincidencia else ""


def normalizar_fechas(fechas: pd.Series, frecuencia: str) -> pd.Series:
    fechas = pd.to_datetime(fechas, errors="coerce")
    if frecuencia == "A":
        return fechas.dt.to_period("Y").dt.start_time
    if frecuencia == "S":
        return fechas.map(
            lambda x: pd.Timestamp(x.year, 1 if x.month <= 6 else 7, 1)
            if pd.notna(x) else pd.NaT
        )
    if frecuencia == "T":
        return fechas.dt.to_period("Q").dt.start_time
    if frecuencia == "M":
        return fechas.dt.to_period("M").dt.start_time
    return fechas.dt.normalize()


def convertir_valor(valor: object) -> object:
    if pd.isna(valor):
        return np.nan
    if isinstance(valor, (int, float, np.number)) and not isinstance(valor, bool):
        return float(valor)
    texto = str(valor).strip()
    if not texto:
        return np.nan
    porcentaje = texto.endswith("%")
    if porcentaje:
        texto = texto[:-1].strip()
    if re.fullmatch(r"-?[\d.,]+", texto):
        if "," in texto:
            texto = texto.replace(".", "").replace(",", ".")
        try:
            return float(texto)
        except ValueError:
            pass
    return str(valor).strip()


def cargar_excel_completo(ruta: Path) -> dict[str, pd.DataFrame]:
    try:
        with pd.ExcelFile(ruta) as libro:
            return {
                hoja: pd.read_excel(libro, sheet_name=hoja, header=None)
                for hoja in libro.sheet_names
            }
    except Exception as exc:
        raise ValueError(f"No se pudo leer {ruta.name}: {exc}") from exc


def crear_indice_excel(excel_data: dict[str, pd.DataFrame]) -> dict[str, tuple[str, int, int]]:
    indice: dict[str, tuple[str, int, int]] = {}
    for hoja, dataframe in excel_data.items():
        for fila, valores in enumerate(dataframe.itertuples(index=False, name=None)):
            for columna, celda in enumerate(valores):
                if pd.isna(celda):
                    continue
                texto = str(celda).strip()
                if texto and texto not in indice:
                    indice[texto] = (hoja, fila, columna)
    return indice


def _columna_fecha(dataframe: pd.DataFrame, fila_id: int, columna_id: int) -> int:
    """Columna de fechas del bloque que empieza debajo del ID.

    Gana la columna cuya primera fecha está más cerca del ID; a igual distancia, la que
    tiene más fechas. Mirar sólo la cantidad en una ventana de 30 filas elegía la columna de
    fechas del bloque siguiente cuando éste era más largo, y la serie salía con los datos de
    otro cuadro (cuadros 63.1 y 64.1 de pobreza).
    """
    muestra = dataframe.iloc[fila_id + 1 : fila_id + 31]
    # Tablas puestas una al lado de la otra: cada una trae su propio índice de tiempo en la fila
    # de los ID («59.2_IT_…», «63.2_INDICE_TIEM…»). Si esa columna tiene fechas, es la del bloque.
    # Sin esto, la tabla de la derecha tomaba las fechas de la primera (cuadro 59.2 de canastas).
    for columna in range(columna_id - 1, -1, -1):
        celda = dataframe.iat[fila_id, columna]
        if isinstance(celda, str) and _INDICE_TIEMPO.match(celda.strip()):
            if any(pd.notna(parse_fecha_manual(valor)) for valor in muestra.iloc[:, columna]):
                return columna
            break  # el índice trae rótulos que no son fechas: vale la búsqueda general
    candidatas = range(min(3, dataframe.shape[1], max(columna_id, 1)))
    mejor_columna, mejor_clave = 0, (len(muestra) + 1, 0)
    for columna in candidatas:
        validas = [pd.notna(parse_fecha_manual(valor)) for valor in muestra.iloc[:, columna]]
        if not any(validas):
            continue
        clave = (validas.index(True), -sum(validas))
        if clave < mejor_clave:
            mejor_columna, mejor_clave = columna, clave
    return mejor_columna


def _tipo_fecha_cruda(valor: object) -> str:
    """Distingue bloques anuales/trimestrales pegados dentro de una hoja."""
    if isinstance(valor, (pd.Timestamp, datetime, np.datetime64)):
        return "fecha"
    texto = str(valor).strip()
    if re.fullmatch(r"\d{4}(?:\.0)?", texto):
        return "anio"
    if _TRIMESTRE.fullmatch(texto):
        return "trimestre"
    if any(texto.lower().startswith(mes) for mes in MESES):
        return "mes"
    return "fecha"


def extraer_serie_desde_indice(
    excel_data: dict[str, pd.DataFrame], ubicacion: tuple[str, int, int]
) -> pd.DataFrame:
    """Extrae una tabla y se detiene al terminar el bloque que contiene el ID."""
    hoja, fila_id, columna_id = ubicacion
    dataframe = excel_data[hoja]
    columna_fecha = _columna_fecha(dataframe, fila_id, columna_id)

    fila_inicio = None
    for fila in range(fila_id + 1, min(fila_id + 1001, len(dataframe))):
        if pd.notna(parse_fecha_manual(dataframe.iat[fila, columna_fecha])):
            fila_inicio = fila
            break
    if fila_inicio is None:
        raise ValueError(f"No hay fechas debajo del ID en la hoja {hoja}")

    tipo_bloque = _tipo_fecha_cruda(dataframe.iat[fila_inicio, columna_fecha])
    fechas: list[object] = []
    valores: list[object] = []
    for fila in range(fila_inicio, len(dataframe)):
        fecha_cruda = dataframe.iat[fila, columna_fecha]
        sin_anio = tipo_bloque == "trimestre" and fechas and _TRIMESTRE_SIN_ANIO.fullmatch(str(fecha_cruda).strip())
        if sin_anio:
            anterior = pd.Timestamp(fechas[-1])
            numero = _NUMERO_TRIMESTRE[sin_anio.group(1).upper()]
            anio = anterior.year + (1 if numero <= anterior.quarter else 0)
            fechas.append(pd.Period(year=anio, quarter=numero, freq="Q").end_time.normalize())
            valores.append(convertir_valor(dataframe.iat[fila, columna_id]))
            continue
        if tipo_bloque in {"anio", "trimestre", "mes"} and _tipo_fecha_cruda(fecha_cruda) != tipo_bloque:
            break
        fecha = parse_fecha_manual(fecha_cruda)
        if pd.isna(fecha):
            break
        fechas.append(fecha)
        valores.append(convertir_valor(dataframe.iat[fila, columna_id]))

    serie = pd.DataFrame({"fecha": pd.DatetimeIndex(fechas), "valor": valores})
    serie = serie[serie["fecha"] <= pd.Timestamp.today().normalize()]
    con_valor = serie["valor"].notna()
    if not con_valor.any():
        raise ValueError(f"El ID encontrado en {hoja} no contiene valores")
    primero, ultimo = con_valor[con_valor].index[[0, -1]]
    serie = serie.loc[primero:ultimo].copy()
    serie = compactar_fechas(serie)
    if serie.empty:
        raise ValueError("No se extrajeron datos válidos")
    return serie


def _ultimo_no_nulo(serie: pd.Series) -> object:
    valores = serie.dropna()
    return valores.iloc[-1] if not valores.empty else np.nan


def compactar_fechas(dataframe: pd.DataFrame) -> pd.DataFrame:
    """Une fechas repetidas conservando el valor no vacío más reciente."""
    if dataframe.empty or "fecha" not in dataframe:
        return dataframe
    dataframe = dataframe.dropna(subset=["fecha"]).copy()
    columnas = [columna for columna in dataframe.columns if columna != "fecha"]
    if dataframe["fecha"].duplicated().any():
        dataframe = dataframe.groupby("fecha", as_index=False, sort=True)[columnas].agg(_ultimo_no_nulo)
    return dataframe.sort_values("fecha").reset_index(drop=True)


# Marca (``DataFrame.attrs``) para las pestañas en que sólo valen las fechas de la entrega nueva.
SOLO_FECHAS_DE_LA_FUENTE = "solo_fechas_de_la_fuente"
# Pestañas que hasta noviembre de 2026 se extraían con fechas corridas (pobreza, indigencia y
# canastas; ver docs/problemas_de_datos.md). El libro trae la serie completa, así que las
# fechas que la base conserva de corridas anteriores y el libro no trae se descartan.
PESTANAS_SIN_FECHAS_VIEJAS = {
    "EMP-LI - Hog-S-f2587", "EMP-LI - Pers-S-0b74f", "EMP-LP - Hog-S-17d17",
    "EMP-LP - Pers-S-42c59", "EMP-CBA y CBT-T-318e0",
}


def fusionar_hoja_bd(existente: pd.DataFrame, nueva: pd.DataFrame, frecuencia: str) -> pd.DataFrame:
    """Conserva el historial y prioriza cada valor publicado en el Excel nuevo."""
    if "fecha" not in nueva or "fecha" not in existente:
        raise ValueError("Las hojas de datos deben contener una columna fecha")
    for nombre, datos in (("existente", existente), ("nueva", nueva)):
        if not datos.columns.is_unique:
            raise ValueError(f"La hoja {nombre} contiene encabezados duplicados")

    def preparar(datos: pd.DataFrame) -> pd.DataFrame:
        resultado = datos.copy()
        resultado["fecha"] = normalizar_fechas(resultado["fecha"], frecuencia)
        resultado = compactar_fechas(resultado)
        return resultado.set_index("fecha")

    anterior, actual = preparar(existente), preparar(nueva)
    if nueva.attrs.get(SOLO_FECHAS_DE_LA_FUENTE) and len(actual):
        # La fuente trae la serie completa: lo que ya no publica (una fecha, o un valor donde
        # ahora hay un vacío) era un error de extracción. Sólo se conservan las columnas ajenas.
        anterior = anterior.loc[anterior.index.isin(actual.index), [c for c in anterior if c not in actual]]
    fusion = actual.combine_first(anterior)
    columnas = [*nueva.columns, *(col for col in existente if col not in nueva)]
    fusion = fusion.reindex(columns=columnas[1:]).sort_index().reset_index()
    return fusion.dropna(how="all", subset=columnas[1:]).reset_index(drop=True)


def _validar_guardado(ruta: Path, dimensiones: dict[str, tuple[int, int]], formatos: dict[str, str]) -> None:
    """Reabre el resultado y comprueba dimensiones, fechas y filas vacías.

    ``dimensiones`` trae (filas, columnas) de cada hoja escrita; no se retienen
    los DataFrame para no duplicar la base en memoria durante el volcado. Se lee
    en modo secuencial, contando las filas: el libro nunca se carga entero.
    """
    libro = load_workbook(ruta, read_only=True, data_only=True)
    try:
        for nombre, (filas, columnas) in dimensiones.items():
            hoja = libro[nombre]
            hoja.reset_dimensions()
            leidas = 0
            for numero, fila in enumerate(hoja.iter_rows(), 1):
                leidas = numero
                if numero == 1:
                    if len(fila) != columnas:
                        raise ValueError(f"Columnas incorrectas en {nombre}: {len(fila)}, esperado {columnas}")
                    if str(fila[0].value).strip().casefold() != "fecha":
                        raise ValueError(f"La primera columna de {nombre} no es fecha")
                    continue
                if all(celda.value is None for celda in fila):
                    raise ValueError(f"Fila completamente vacía en {nombre}, fila {numero}")
                if fila[0].value is None:
                    raise ValueError(f"Fecha vacía en {nombre}, fila {numero}")
                if fila[0].number_format != formatos[nombre]:
                    raise ValueError(f"Formato de fecha incorrecto en {nombre}, fila {numero}")
            if leidas != filas + 1:
                raise ValueError(f"Filas incorrectas en {nombre}: {leidas}, esperado {filas + 1}")
    finally:
        libro.close()


def avisar_hojas_obsoletas(obsoletas: set[str] | None, hojas, existentes) -> list[str]:
    """Hojas propias que la entrega nueva no trajo. No se borran: AGENTS.md prohíbe
    borrar datos de BD.xlsx porque la fuente dejó de publicarlos (una pestaña que
    no se pudo leer o que la fuente renombró perdería toda su historia); sus
    series quedan en el índice como DISCONTINUADA."""
    escritas = {str(nombre).strip()[:31] for nombre in hojas}
    sobrantes = sorted(({str(n).strip()[:31] for n in obsoletas or set()} - escritas) & set(existentes))
    sobrantes = [n for n in sobrantes if n not in HOJAS_ADMINISTRATIVAS | HOJAS_AJENAS_IED]
    if sobrantes:
        print(f"Aviso: {len(sobrantes)} hojas propias sin datos nuevos se conservan: {', '.join(sobrantes[:10])}", flush=True)
    return sobrantes


def reemplazar_con_reintentos(temporal: Path, ruta: Path, intentos: int = 8) -> None:
    """Reemplazo atómico; en Windows la web u otro lector puede tener abierto el libro unos segundos."""
    for intento in range(intentos):
        try:
            temporal.replace(ruta)
            return
        except PermissionError:
            if intento == intentos - 1:
                raise
            time.sleep(min(intento + 1, 5))


def _valor_excel(valor: object) -> object:
    if valor is None or valor is pd.NaT:
        return None
    if isinstance(valor, float) and np.isnan(valor):
        return None
    if isinstance(valor, pd.Timestamp):
        return valor.to_pydatetime()
    if isinstance(valor, np.generic):
        valor = valor.item()
        return None if isinstance(valor, float) and np.isnan(valor) else valor
    return valor


def _leer_hoja_secuencial(hoja) -> pd.DataFrame:
    """Una hoja del libro abierto en modo secuencial, como tabla con su encabezado."""
    hoja.reset_dimensions()
    filas = [fila for fila in hoja.iter_rows(values_only=True) if any(valor is not None for valor in fila)]
    if not filas:
        return pd.DataFrame()
    ancho = max(len(fila) for fila in filas)
    while ancho > 1 and all(len(fila) < ancho or fila[ancho - 1] is None for fila in filas):
        ancho -= 1
    tabla = pd.DataFrame([list(fila[:ancho]) + [None] * (ancho - len(fila)) for fila in filas[1:]],
                         columns=list(filas[0][:ancho]))
    return tabla.dropna(how="all").reset_index(drop=True)


def _escribir_tabla(destino, nombre: str, datos: pd.DataFrame, formato: str) -> None:
    from openpyxl.cell import WriteOnlyCell
    hoja = destino.create_sheet(nombre)
    hoja.freeze_panes = "B2"
    hoja.append(list(datos.columns))
    for fila in datos.itertuples(index=False, name=None):
        valores = [_valor_excel(valor) for valor in fila]
        if valores[0] is not None:
            celda = WriteOnlyCell(hoja, value=valores[0])
            celda.number_format = formato
            valores[0] = celda
        hoja.append(valores)


def _copiar_hoja(destino, origen) -> None:
    """Pasa una hoja que no cambió, fila por fila, con el formato de su columna de fechas."""
    from openpyxl.cell import WriteOnlyCell
    origen.reset_dimensions()
    hoja = destino.create_sheet(origen.title)
    es_datos = None
    for fila in origen.iter_rows():
        if es_datos is None:
            es_datos = bool(fila) and str(fila[0].value).strip().casefold() == "fecha"
            if es_datos:
                hoja.freeze_panes = "B2"
            hoja.append([celda.value for celda in fila])
            continue
        valores = [celda.value for celda in fila]
        if es_datos and valores and valores[0] is not None:
            celda = WriteOnlyCell(hoja, value=valores[0])
            celda.number_format = fila[0].number_format
            valores[0] = celda
        hoja.append(valores)


def guardar_datos_preservando_formato(
    ruta: Path,
    hojas: dict[str, pd.DataFrame],
    frecuencias: dict[str, str] | None = None,
    hojas_obsoletas: set[str] | None = None,
) -> None:
    """Recrea hojas limpias y publica el libro sólo después de validarlo.

    Dentro de un lote (``tools.lote.abrir``, lo usa ``main.py``) las hojas se
    acumulan fusionadas y el libro se escribe una sola vez al final.

    El libro nunca se carga entero: se lee y se escribe en modo secuencial, una
    hoja por vez (las que no cambian se copian fila por fila). Cargarlo completo
    con openpyxl pedía 2,4 GB y no entraba en un servidor de 2 GB.
    """
    from openpyxl import Workbook
    from tools import lote
    frecuencias = frecuencias or {nombre: frecuencia_de_pestana(nombre) for nombre in hojas}
    if lote.activo():
        lote.actual().encolar(ruta, hojas, frecuencias, hojas_obsoletas or set(), fusionar_hoja_bd)
        return
    temporal = ruta.with_name(f"{ruta.stem}.actualizacion{ruta.suffix}")
    formatos = {"A": "yyyy", "S": "yyyy-mm", "T": "yyyy-mm", "M": "yyyy-mm", "D": "yyyy-mm-dd"}
    formatos_hojas = {nombre: formatos.get(frecuencias.get(nombre, ""), "yyyy-mm-dd") for nombre in hojas}
    hojas_guardadas: dict[str, tuple[int, int]] = {}
    por_nombre = {str(nombre).strip()[:31]: nombre for nombre in hojas}

    origen = load_workbook(ruta, read_only=True, data_only=True) if ruta.is_file() else None
    existentes = list(origen.sheetnames) if origen is not None else []
    avisar_hojas_obsoletas(hojas_obsoletas, hojas, existentes)
    destino = Workbook(write_only=True)

    def escribir(nombre_hoja: str, anterior: pd.DataFrame | None) -> None:
        nombre = por_nombre[nombre_hoja]
        datos = hojas[nombre]
        if anterior is not None and not anterior.empty:
            if anterior.columns[0] != "fecha":
                raise ValueError(f"La hoja {nombre_hoja} existente no tiene encabezado fecha")
            datos = fusionar_hoja_bd(anterior, datos, frecuencias.get(nombre, "D"))
        hojas_guardadas[nombre] = (len(datos), len(datos.columns))
        _escribir_tabla(destino, nombre_hoja, datos, formatos_hojas[nombre])

    try:
        try:
            for nombre_hoja in existentes:
                if nombre_hoja in por_nombre:
                    escribir(nombre_hoja, _leer_hoja_secuencial(origen[nombre_hoja]))
                else:
                    _copiar_hoja(destino, origen[nombre_hoja])
            for nombre_hoja in por_nombre:
                if nombre_hoja not in existentes:
                    escribir(nombre_hoja, None)
            if not destino.sheetnames:
                destino.create_sheet("Sin datos")
            destino.save(temporal)
        finally:
            if origen is not None:
                origen.close()
        # La validación usa los nombres de 31 caracteres con que quedaron las hojas.
        _validar_guardado(temporal, {str(n).strip()[:31]: d for n, d in hojas_guardadas.items()},
                          {str(n).strip()[:31]: f for n, f in formatos_hojas.items()})
        reemplazar_con_reintentos(temporal, ruta)
    except Exception:
        temporal.unlink(missing_ok=True)
        raise


class _LibrosDeAUno:
    """``libros[nombre]`` carga el libro pedido y suelta el anterior."""

    def __init__(self, archivos: dict[str, Path]) -> None:
        self._archivos = archivos
        self._nombre: str | None = None
        self._libro: dict[str, pd.DataFrame] = {}

    def __getitem__(self, nombre: str) -> dict[str, pd.DataFrame]:
        if nombre != self._nombre:
            self._libro = {}
            self._libro = cargar_excel_completo(self._archivos[nombre])
            self._nombre = nombre
        return self._libro


def procesar_datos(descargar: bool = True) -> dict[str, int]:
    """Ejecuta el flujo completo del IED y actualiza BD.xlsx."""
    escribir_log("SISTEMA", "INICIO", "Inicio de la extracción IED")
    if descargar:
        archivos = descargar_excels()
    else:
        archivos = {nombre: CARPETA_FUENTE / nombre for nombre in EXCEL_URLS if (CARPETA_FUENTE / nombre).exists()}
    faltantes = set(EXCEL_URLS) - set(archivos)
    if faltantes:
        raise RuntimeError(f"Faltan libros del IED: {', '.join(sorted(faltantes))}")

    # Primero el índice de cada libro y después la extracción, siempre con un solo
    # libro en memoria: los ocho juntos ocupaban 1 GB.
    indices: dict[str, dict[str, tuple[str, int, int]]] = {}
    for nombre, ruta in tqdm(archivos.items(), desc="Indexando libros IED"):
        indices[nombre] = crear_indice_excel(cargar_excel_completo(ruta))
    libros = _LibrosDeAUno(archivos)

    existentes = load_existing_catalog()
    hojas_obsoletas = set(existentes.get("Pestaña BD", pd.Series(dtype=str)).dropna().astype(str))
    hojas_salida, inventario, errores = discover_and_extract(
        libros, indices, existentes, extraer_serie_desde_indice, normalizar_fechas
    )
    frecuencias = {
        pestana: str(grupo["Frecuencia"].iloc[0])
        for pestana, grupo in inventario.groupby("Pestaña BD")
    }
    for pestana in PESTANAS_SIN_FECHAS_VIEJAS & set(hojas_salida):
        hojas_salida[pestana].attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    guardar_datos_preservando_formato(
        ARCHIVO_BD, hojas_salida, frecuencias=frecuencias, hojas_obsoletas=hojas_obsoletas
    )
    from tools.generar_codificacion import generar as generar_codificacion
    generar_codificacion(inventario)

    for id_serie, error in errores:
        escribir_log(id_serie, "ERROR", error)
    resumen = {"total": len(inventario) + len(errores), "exitosas": len(inventario), "fallidas": len(errores)}
    escribir_log("SISTEMA", "FIN", str(resumen))
    print(f"\nIED terminado: {len(inventario)}/{resumen['total']} series; errores: {len(errores)}")
    return resumen


PROPORCION_FALLIDAS_TOLERADA = 0.02


def ejecutar() -> None:
    resumen = procesar_datos(descargar=True)
    if resumen["fallidas"]:
        mensaje = (f"IED terminó con {resumen['fallidas']} de {resumen['total']} series fallidas; "
                   "consulte el log para ver el detalle")
        # Unas pocas series sin valores (datasets que datos.gob.ar dejó de
        # cargar, como 41.2 «Productos industriales») no son una falla de la
        # corrida: quedan en el log y el índice las conserva como discontinuadas.
        if resumen["fallidas"] > PROPORCION_FALLIDAS_TOLERADA * resumen["total"]:
            raise RuntimeError(mensaje)
        print(f"AVISO: {mensaje}", flush=True)
