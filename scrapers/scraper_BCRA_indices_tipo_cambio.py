"""Descarga e incorpora los índices de tipo de cambio publicados por el BCRA."""

from __future__ import annotations

from pathlib import Path
import re
import unicodedata

import pandas as pd
import requests
from openpyxl import load_workbook


RAIZ_PROYECTO = Path(__file__).resolve().parents[1]
ARCHIVO_BD = RAIZ_PROYECTO / "BD.xlsx"
CARPETA_FUENTE = RAIZ_PROYECTO / "fuentes_BD" / "BCRA" / "IndicesTipoCambio"
PAGINA_FUENTE = "https://www.bcra.gob.ar/indices-de-tipo-de-cambio-multilateral/"
CODIGO_FUENTE = "bcra-itc"
# Entre el 16 y el 19/10/2026 el BCRA pasó a publicar los dos libros con otro nombre (``itcrm-serie.xlsx``,
# ``itcnm-serie.xlsx``) sin avisar; los viejos siguen contestando 200 con el contenido del 16/10. La clave
# (nombre local) no cambia: es parte del ID de cada serie y del mapeo de coyuntura.
EXCEL_URLS = {
    "ITCRMSerie.xlsx": "https://www.bcra.gob.ar/archivos/Pdfs/PublicacionesEstadisticas/itcrm-serie.xlsx",
    "ITCNMSerie.xlsx": "https://www.bcra.gob.ar/archivos/Pdfs/PublicacionesEstadisticas/itcnm-serie.xlsx",
}
# Control de frescura: el ITCRM diario se publica todos los días (con estimaciones para los precios que
# faltan); si el último dato tiene más de estos días, o la página ya no enlaza los libros que se bajan,
# queda un AVISO en «Estado corrida».
DIAS_FRESCURA = 10
NOTA_REVISION = ("En octubre de 2026 el BCRA pasó a publicar el ITCRM en un archivo nuevo (itcrm-serie.xlsx) y "
                 "revisó datos anteriores, sobre todo desde agosto de 2026 (hasta 5 %); la base tomó la versión "
                 "nueva el 14/12/2026.")
HOJAS = {
    ("ITCRMSerie.xlsx", "ITCRM y bilaterales"): ("BCRA ITCRM D", "D", "Índices de tipo de cambio real"),
    ("ITCRMSerie.xlsx", "ITCRM y bilaterales prom. mens."): ("BCRA ITCRM M", "M", "Índices de tipo de cambio real"),
    ("ITCNMSerie.xlsx", "ITCNM y bilaterales"): ("BCRA ITCNM D", "D", "Índices de tipo de cambio nominal"),
    ("ITCNMSerie.xlsx", "ITCNM y bilaterales prom. mens."): ("BCRA ITCNM M", "M", "Índices de tipo de cambio nominal"),
    ("ITCRMSerie.xlsx", "Ponderadores"): ("BCRA Ponderadores M", "M", "Ponderadores de comercio de manufacturas"),
}
HOJAS_ADMINISTRADAS = {config[0] for config in HOJAS.values()}
# Desde octubre de 2026 el BCRA responde 403 a clientes que no se presentan como
# navegador; el dato es público y no hay otro canal automático vigente (la API
# monetaria no publica el ITCRM y datos.gob.ar lo dejó en enero de 2026).
CABECERAS_NAVEGADOR = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/130.0 Safari/537.36",
    "Referer": PAGINA_FUENTE,
}


def _sesion() -> requests.Session:
    sesion = requests.Session()
    sesion.headers["User-Agent"] = "EcoSeriesScraper/1.0 (datos públicos BCRA)"
    return sesion


def _excel_valido(ruta: Path) -> bool:
    if not ruta.is_file() or ruta.stat().st_size < 1_000:
        return False
    try:
        libro = load_workbook(ruta, read_only=True, data_only=True)
        valido = all(hoja in libro.sheetnames for archivo, hoja in HOJAS if archivo == ruta.name)
        libro.close()
        return valido
    except Exception:
        return False


def _bajar(sesion: requests.Session, url: str, destino: Path, cabeceras: dict[str, str] | None = None) -> None:
    with sesion.get(url, stream=True, timeout=(20, 180), headers=cabeceras) as respuesta:
        respuesta.raise_for_status()
        with destino.open("wb") as archivo:
            for bloque in respuesta.iter_content(64 * 1024):
                if bloque:
                    archivo.write(bloque)


def descargar_excels() -> dict[str, Path]:
    """Publica cada descarga atómicamente y reutiliza la última copia si la red falla."""
    CARPETA_FUENTE.mkdir(parents=True, exist_ok=True)
    resultados: dict[str, Path] = {}
    with _sesion() as sesion:
        for nombre, url in EXCEL_URLS.items():
            destino = CARPETA_FUENTE / nombre
            temporal = destino.with_name(f"{destino.stem}.descarga.xlsx")
            try:
                try:
                    _bajar(sesion, url, temporal)
                except requests.HTTPError as exc:
                    if exc.response is None or exc.response.status_code != 403:
                        raise
                    print(f"BCRA ITC: 403 en {nombre}; se reintenta como navegador", flush=True)
                    _bajar(sesion, url, temporal, CABECERAS_NAVEGADOR)
                if not _excel_valido(temporal):
                    raise ValueError(f"La descarga de {nombre} no es un Excel BCRA válido")
                temporal.replace(destino)
            except (OSError, requests.RequestException, ValueError):
                if not _excel_valido(destino):
                    raise
                print(f"BCRA ITC: se reutiliza la copia local de {nombre}", flush=True)
            finally:
                temporal.unlink(missing_ok=True)
            resultados[nombre] = destino
    return resultados


def _texto(valor: object) -> str:
    return re.sub(r"\s+", " ", str(valor or "")).strip()


def _slug(valor: str) -> str:
    normal = unicodedata.normalize("NFKD", valor).encode("ascii", "ignore").decode().casefold()
    return re.sub(r"[^a-z0-9]+", "-", normal).strip("-")


def leer_hoja(ruta: Path, hoja: str, frecuencia: str) -> pd.DataFrame:
    """Lee el bloque tabular, elimina adornos y normaliza fechas al inicio del período."""
    datos = pd.read_excel(ruta, sheet_name=hoja, header=1)
    datos = datos.dropna(axis=1, how="all").dropna(how="all")
    if datos.empty or len(datos.columns) < 2:
        raise ValueError(f"{ruta.name}/{hoja} no contiene series")
    columnas = [_texto(columna) for columna in datos.columns]
    columnas[0] = "fecha"
    datos.columns = columnas
    datos["fecha"] = pd.to_datetime(datos["fecha"], errors="coerce")
    for columna in columnas[1:]:
        datos[columna] = pd.to_numeric(datos[columna], errors="coerce")
    datos = datos.dropna(subset=["fecha"])
    datos = datos.dropna(subset=columnas[1:], how="all")
    if frecuencia == "M":
        datos["fecha"] = datos["fecha"].dt.to_period("M").dt.to_timestamp()
    if datos["fecha"].duplicated().any() or not datos["fecha"].is_monotonic_increasing:
        raise ValueError(f"Fechas duplicadas o desordenadas en {ruta.name}/{hoja}")
    return datos.reset_index(drop=True)


def construir_salida(archivos: dict[str, Path]) -> tuple[dict[str, pd.DataFrame], pd.DataFrame]:
    hojas_salida: dict[str, pd.DataFrame] = {}
    inventario: list[dict[str, object]] = []
    for (archivo, hoja_origen), (hoja_bd, frecuencia, tema) in HOJAS.items():
        datos = leer_hoja(archivos[archivo], hoja_origen, frecuencia)
        hojas_salida[hoja_bd] = datos
        es_ponderador = hoja_origen == "Ponderadores"
        for columna in datos.columns[1:]:
            id_origen = f"{archivo}|{hoja_origen}|{columna}"
            nombre = f"{columna} ({'mensual' if frecuencia == 'M' else 'diario'})"
            descripcion = (
                "Participación porcentual del socio comercial en el promedio móvil de 12 meses "
                "del comercio argentino de manufacturas."
                if es_ponderador else
                f"{columna}, índice Laspeyres geométrico encadenado publicado por el BCRA. {NOTA_REVISION}"
            )
            inventario.append({
                "ID": id_origen,
                "Código fuente": CODIGO_FUENTE,
                "Nombre serie": nombre,
                "Variable": _slug(columna),
                "Unidades": "Porcentaje" if es_ponderador else "Índice 17-dic-2015=100",
                "Valoración": "No aplica / no informado",
                "Descripción": descripcion,
                "Frecuencia": frecuencia,
                "Pestaña BD": hoja_bd,
                "Columna BD": columna,
                "Archivo origen": archivo,
                "Hoja origen": hoja_origen,
                "Origen": "Banco Central de la República Argentina (BCRA)",
                "Fuente": PAGINA_FUENTE,
                "Catálogo ID": "bcra-indices-tipo-cambio",
                "Dataset ID": "ITCRM" if "ITCRM" in archivo else "ITCNM",
                "Título dataset": tema,
                "Tema dataset": "Tipo de cambio",
                "Responsable dataset": "Banco Central de la República Argentina (BCRA)",
                "Fuente de valores": "Excel BCRA",
                "Fecha inicio": datos.loc[datos[columna].notna(), "fecha"].min(),
                "Fecha fin": datos.loc[datos[columna].notna(), "fecha"].max(),
                "Estado": "VIGENTE",
            })
    return hojas_salida, pd.DataFrame(inventario)


def enlaces_de_la_pagina(html: str) -> set[str]:
    """Nombres (en minúsculas) de los .xlsx que enlaza la página de los índices."""
    return {nombre.casefold() for nombre in re.findall(r"""href=["'][^"']*/([^/"']+\.xlsx)["']""", html)}


def avisos_frescura(ultimo: pd.Timestamp, hoy: pd.Timestamp | None = None, html: str | None = None,
                    descargar: bool = False) -> list[str]:
    """AVISO si el ITCRM diario quedó viejo o si la página enlaza otros libros que los que se bajan."""
    hoy = (hoy or pd.Timestamp.today()).normalize()
    avisos = []
    dias = (hoy - pd.Timestamp(ultimo).normalize()).days
    if dias > DIAS_FRESCURA:
        avisos.append(f"AVISO BCRA ITC: el ITCRM diario llega a {pd.Timestamp(ultimo):%d/%m/%Y} (hace {dias} días): "
                      f"revisar en {PAGINA_FUENTE} si cambió el archivo")
    if html is None and descargar:
        try:
            with _sesion() as sesion:
                respuesta = sesion.get(PAGINA_FUENTE, timeout=(15, 60))
                if respuesta.status_code == 403:
                    respuesta = sesion.get(PAGINA_FUENTE, timeout=(15, 60), headers=CABECERAS_NAVEGADOR)
                respuesta.raise_for_status()
                html = respuesta.text
        except requests.RequestException:
            html = None
    if html is not None:
        enlazados = enlaces_de_la_pagina(html)
        faltan = [url.rsplit("/", 1)[1] for url in EXCEL_URLS.values()
                  if url.rsplit("/", 1)[1].casefold() not in enlazados]
        if faltan:
            avisos.append(f"AVISO BCRA ITC: la página ya no enlaza {', '.join(faltan)} (enlaza "
                          f"{', '.join(sorted(enlazados)) or 'ningún .xlsx'}): revisar EXCEL_URLS")
    return avisos


def _guardar_hojas(hojas: dict[str, pd.DataFrame]) -> None:
    from scrapers.scraper_IED import guardar_datos_preservando_formato
    frecuencias = {nombre: ("D" if nombre.endswith(" D") else "M") for nombre in hojas}
    guardar_datos_preservando_formato(
        ARCHIVO_BD, hojas, frecuencias=frecuencias,
        hojas_obsoletas=HOJAS_ADMINISTRADAS - set(hojas),
    )


def procesar(descargar: bool = True) -> dict[str, int]:
    archivos = descargar_excels() if descargar else {
        nombre: CARPETA_FUENTE / nombre for nombre in EXCEL_URLS
    }
    faltantes = [nombre for nombre, ruta in archivos.items() if not _excel_valido(ruta)]
    if faltantes:
        raise FileNotFoundError(f"Faltan Excel BCRA válidos: {', '.join(faltantes)}")
    hojas, inventario = construir_salida(archivos)
    for aviso in avisos_frescura(hojas["BCRA ITCRM D"]["fecha"].max(), descargar=descargar):
        print(aviso, flush=True)
    _guardar_hojas(hojas)
    from tools.generar_codificacion import generar
    from tools.generar_codificacion import cargar_indice
    actual = cargar_indice()
    actual = actual[actual["Código fuente"].astype(str).ne(CODIGO_FUENTE)]
    generar(pd.concat([actual, inventario], ignore_index=True))
    resumen = {"series": len(inventario), "hojas": len(hojas)}
    print(f"BCRA índices de tipo de cambio terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar(descargar=True)


if __name__ == "__main__":
    ejecutar()
