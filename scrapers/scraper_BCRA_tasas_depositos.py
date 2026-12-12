"""Procesa las series diarias de tasas y saldos de depositos del BCRA.

El BCRA publica un libro por año (``pasAAAA.xls``). Los años cerrados se bajan una
vez a ``fuentes_BD/BCRA/TasasDepositos/`` y el del año en curso en cada corrida.
Cada serie es (hoja, código publicado): el ID es ``hoja|código``, igual en todos
los años, y la unión de los libros arma su historia (el año más nuevo manda
cuando dos libros traen la misma fecha).
"""

from __future__ import annotations

from datetime import date, datetime
import gc
import hashlib
from pathlib import Path
import re
from typing import Iterable

import pandas as pd
import requests
import xlrd


RAIZ_PROYECTO = Path(__file__).resolve().parents[1]
ARCHIVO_BD = RAIZ_PROYECTO / "BD.xlsx"
CARPETA_FUENTE = RAIZ_PROYECTO / "fuentes_BD" / "BCRA" / "TasasDepositos"
EXCEL_URL = "https://www.bcra.gob.ar/archivos/Pdfs/PublicacionesEstadisticas/pas{anio}.xls"
PAGINA_FUENTE = "https://www.bcra.gob.ar/publicaciones-y-estadisticas/series-diarias-de-tasas-de-interes-y-montos-colocados-saldos-de-depositos/"
CODIGO_FUENTE = "bcra-pas"
HOJAS_EXCLUIDAS = {"Indice", "Observaciones"}
FILA_CODIGOS = 25
FILA_DATOS = 26
# Primer año que se lee. En la v1 la historia se corta para que BD.xlsx (versionado
# en GitHub y leído entero por Streamlit) no crezca de más; la v2 (SQLite) la trae
# desde 1993, el primer libro con la fila de códigos publicados (los de 1985 a 1992
# no la traen, así que no tienen una identidad «hoja|código»).
PRIMER_ANIO = 2020
# Hojas cuyo código publicado cambió de significado: sólo se leen desde ese año.
# En 2000-2004 las hojas Estra_dia* numeran los códigos corridos (pasdes10 es una
# tasa en 2004 y un monto desde 2005) y tienen otras aperturas; desde 2005 cada
# código conserva su rótulo y su escala.
PRIMER_ANIO_POR_HOJA = {"Estra_dia": 2005}
# Un año cerrado se da por definitivo si la copia se bajó después de esta fecha del
# año siguiente (el BCRA completa las últimas ruedas de diciembre en enero).
CIERRE_DEFINITIVO = (2, 1)


def _sesion() -> requests.Session:
    sesion = requests.Session()
    sesion.headers["User-Agent"] = "EcoSeriesScraper/1.0 (datos publicos BCRA)"
    return sesion


def ruta_anio(anio: int, carpeta: Path | None = None) -> Path:
    return (carpeta or CARPETA_FUENTE) / f"pas{anio}.xls"


def anio_de(ruta: Path) -> int:
    coincidencia = re.fullmatch(r"pas(\d{4})", ruta.stem)
    if not coincidencia:
        raise ValueError(f"{ruta.name} no es un libro pasAAAA.xls")
    return int(coincidencia.group(1))


def _excel_valido(ruta: Path) -> bool:
    if not ruta.is_file() or ruta.stat().st_size < 20_000:
        return False
    try:
        libro = xlrd.open_workbook(ruta, on_demand=True)
        valido = "Totales_diarios" in libro.sheet_names()
        libro.release_resources()
        return valido
    except Exception:
        return False


def _es_definitivo(ruta: Path, anio: int) -> bool:
    mes, dia = CIERRE_DEFINITIVO
    bajado = datetime.fromtimestamp(ruta.stat().st_mtime)
    return bajado >= datetime(anio + 1, mes, dia)


def _bajar(url: str, destino: Path) -> bool:
    """Baja ``url`` a ``destino`` sólo si es un libro válido; si no, deja lo que había."""
    temporal = destino.with_name(destino.stem + ".descarga.xls")
    try:
        with _sesion().get(url, stream=True, timeout=(20, 240)) as respuesta:
            respuesta.raise_for_status()
            with temporal.open("wb") as archivo:
                for bloque in respuesta.iter_content(64 * 1024):
                    if bloque:
                        archivo.write(bloque)
        if not _excel_valido(temporal):
            raise ValueError(f"{url} no es el XLS de tasas y depositos del BCRA")
        temporal.replace(destino)
        return True
    except (OSError, requests.RequestException, ValueError) as exc:
        print(f"BCRA PAS: no se pudo bajar {url} ({exc})", flush=True)
        return False
    finally:
        temporal.unlink(missing_ok=True)


def descargar_libros(hoy: date | None = None, carpeta: Path | None = None) -> list[Path]:
    """Libros de ``PRIMER_ANIO`` al año en curso, del más viejo al más nuevo.

    El año en curso (o, en enero, el último publicado) se baja siempre; un año
    cerrado sólo si falta su copia o si se bajó antes de que fuera definitivo.
    Un año cerrado que no se pudo bajar y no tiene copia se saltea con un aviso:
    sus datos ya guardados no se borran y la próxima corrida lo reintenta.
    """
    carpeta = carpeta or CARPETA_FUENTE
    carpeta.mkdir(parents=True, exist_ok=True)
    anio_actual = (hoy or date.today()).year
    ultimo: int | None = None
    for anio in (anio_actual, anio_actual - 1):
        if _bajar(EXCEL_URL.format(anio=anio), ruta_anio(anio, carpeta)):
            ultimo = anio
            break
    if ultimo is None:
        locales = [anio for anio in (anio_actual, anio_actual - 1) if _excel_valido(ruta_anio(anio, carpeta))]
        if not locales:
            raise RuntimeError("No se pudo descargar el libro de tasas y depositos del año en curso")
        ultimo = locales[0]
        print(f"BCRA PAS: se reutiliza la copia local de pas{ultimo}.xls", flush=True)
    rutas: list[Path] = []
    for anio in range(PRIMER_ANIO, ultimo + 1):
        ruta = ruta_anio(anio, carpeta)
        if anio < ultimo and not (_excel_valido(ruta) and _es_definitivo(ruta, anio)):
            _bajar(EXCEL_URL.format(anio=anio), ruta)
        if _excel_valido(ruta):
            rutas.append(ruta)
        else:
            print(f"BCRA PAS: falta pas{anio}.xls; se saltea en esta corrida", flush=True)
    return rutas


def libros_locales(carpeta: Path | None = None) -> list[Path]:
    """Copias locales válidas, del año más viejo al más nuevo (sin descargar)."""
    carpeta = carpeta or CARPETA_FUENTE
    rutas = [r for r in carpeta.glob("pas*.xls") if re.fullmatch(r"pas\d{4}", r.stem)]
    rutas = [r for r in rutas if anio_de(r) >= PRIMER_ANIO and _excel_valido(r)]
    return sorted(rutas, key=anio_de)


def _texto(valor: object) -> str:
    return re.sub(r"\s+", " ", str(valor or "")).strip()


def _nombre_hoja_bd(nombre: str) -> str:
    limpio = re.sub(r"[\\/*?:\[\]]", "-", nombre).strip()
    digest = hashlib.sha1(nombre.encode()).hexdigest()[:4]
    return f"PAS-{limpio[:22]}-{digest}"[:31]


def _valor_encabezado(hoja, fila: int, columna: int) -> object:
    valor = hoja.cell_value(fila, columna)
    if valor not in (None, ""):
        return valor
    for fila_ini, fila_fin, col_ini, col_fin in hoja.merged_cells:
        if fila_ini <= fila < fila_fin and col_ini <= columna < col_fin:
            return hoja.cell_value(fila_ini, col_ini)
    return ""


def _nombre_serie(hoja, columna: int, codigo: str) -> str:
    partes: list[str] = []
    for fila in range(15, FILA_CODIGOS):
        parte = _texto(_valor_encabezado(hoja, fila, columna))
        if parte and parte.casefold() not in {p.casefold() for p in partes}:
            partes.append(parte)
    detalle = " - ".join(partes)
    return f"{hoja.name}: {detalle}" if detalle else f"{hoja.name}: {codigo}"


def _unidad(nombre: str) -> str:
    texto = nombre.casefold()
    if "tasa" in texto or "interes" in texto or "interés" in texto:
        return "Porcentaje nominal anual"
    if "plazo" in texto:
        return "Dias"
    return "Miles de la moneda de origen"


def hoja_admitida(nombre_hoja: str, anio: int) -> bool:
    if nombre_hoja in HOJAS_EXCLUIDAS:
        return False
    for prefijo, desde in PRIMER_ANIO_POR_HOJA.items():
        if nombre_hoja.startswith(prefijo) and anio < desde:
            return False
    return True


def leer_libro(ruta: Path, anio: int | None = None) -> tuple[dict[str, pd.DataFrame], dict[str, tuple[str, str, str]]]:
    """Un libro: hoja de la base -> datos, y ID -> (hoja de origen, código, nombre)."""
    anio = anio_de(ruta) if anio is None else anio
    libro = xlrd.open_workbook(ruta, formatting_info=True, on_demand=True)
    hojas: dict[str, pd.DataFrame] = {}
    metadatos: dict[str, tuple[str, str, str]] = {}
    try:
        for nombre_hoja in libro.sheet_names():
            if not hoja_admitida(nombre_hoja, anio):
                continue
            hoja = libro.sheet_by_name(nombre_hoja)
            if hoja.nrows <= FILA_DATOS:
                libro.unload_sheet(nombre_hoja)
                continue
            codigos = {
                columna: _texto(hoja.cell_value(FILA_CODIGOS, columna))
                for columna in range(3, hoja.ncols)
            }
            codigos = {columna: codigo for columna, codigo in codigos.items() if codigo}
            if len(set(codigos.values())) != len(codigos):
                raise ValueError(f"pas{anio}.xls, hoja {nombre_hoja}: códigos repetidos")
            if not codigos:
                libro.unload_sheet(nombre_hoja)
                continue
            fechas = pd.to_numeric(
                pd.Series([hoja.cell_value(fila, 2) for fila in range(FILA_DATOS, hoja.nrows)]),
                errors="coerce",
            )
            fechas = pd.to_datetime(
                fechas.astype("Int64").astype(str), format="%Y%m%d", errors="coerce"
            )
            valores: dict[str, object] = {"fecha": fechas}
            for columna, codigo in codigos.items():
                valores[codigo] = pd.to_numeric(
                    [hoja.cell_value(fila, columna) for fila in range(FILA_DATOS, hoja.nrows)],
                    errors="coerce",
                )
                metadatos[f"{nombre_hoja}|{codigo}"] = (nombre_hoja, codigo, _nombre_serie(hoja, columna, codigo))
            datos = pd.DataFrame(valores)
            datos = datos.dropna(subset=["fecha"]).dropna(subset=list(codigos.values()), how="all")
            hojas[_nombre_hoja_bd(nombre_hoja)] = datos
            libro.unload_sheet(nombre_hoja)
    finally:
        libro.release_resources()
    return hojas, metadatos


def _inventario_fila(identificador: str, hoja_origen: str, codigo: str, nombre: str,
                     frecuencia: str, archivo: str, fechas_serie: pd.Series, estado: str) -> dict[str, object]:
    return {
        "ID": identificador, "Código fuente": CODIGO_FUENTE,
        "Nombre serie": nombre, "Variable": codigo,
        "Unidades": _unidad(nombre), "Valoración": "No aplica / no informado",
        "Descripción": nombre, "Frecuencia": frecuencia, "Pestaña BD": _nombre_hoja_bd(hoja_origen),
        "Columna BD": codigo, "Archivo origen": archivo,
        "Hoja origen": hoja_origen,
        "Origen": "Banco Central de la República Argentina (BCRA)",
        "Fuente": PAGINA_FUENTE, "Catálogo ID": "bcra-pas",
        "Dataset ID": "tasas-depositos-diarios",
        "Título dataset": "Series diarias de tasas de interés y montos colocados / saldos de depósitos",
        "Tema dataset": "BCRA / Estadísticas monetarias y financieras / Tasas de interés y depósitos",
        "Responsable dataset": "Banco Central de la República Argentina (BCRA)",
        "Fuente de valores": "Excel BCRA",
        "Fecha inicio": fechas_serie.min() if len(fechas_serie) else None,
        "Fecha fin": fechas_serie.max() if len(fechas_serie) else None,
        "Estado": estado,
    }


def unir_anios(lista: list[pd.DataFrame]) -> pd.DataFrame:
    """Une las tablas de una hoja, del libro más viejo al más nuevo.

    Valor por valor, como ``fusionar_hoja_bd``: ante una fecha repetida manda el
    libro más nuevo, y lo que ese libro no trae (una columna que dejó de publicar)
    lo completa el anterior.
    """
    union: pd.DataFrame | None = None
    columnas: list[str] = []
    for datos in reversed(lista):
        columnas += [c for c in datos.columns if c != "fecha" and c not in columnas]
    for datos in lista:
        datos = datos.drop_duplicates("fecha", keep="last").set_index("fecha")
        union = datos if union is None else datos.combine_first(union)
    union = union.reindex(columns=columnas).sort_index()
    return union.dropna(how="all").reset_index()


def construir_salida(rutas: Path | Iterable[Path]) -> tuple[dict[str, pd.DataFrame], pd.DataFrame]:
    """Une los libros (uno por vez, del más viejo al más nuevo) en hojas e inventario.

    La serie toma el nombre y el archivo del libro más nuevo que la trae. Es VIGENTE
    si la trae el libro más nuevo y DISCONTINUADA si sólo está en años anteriores
    (la misma regla que ``_discontinuadas`` del generador del índice).
    """
    rutas = [rutas] if isinstance(rutas, Path) else sorted(rutas, key=anio_de)
    if not rutas:
        raise ValueError("No hay libros de tasas y depositos para procesar")
    partes: dict[str, list[pd.DataFrame]] = {}
    metadatos: dict[str, tuple[str, str, str, str]] = {}
    vigentes: set[str] = set()
    for posicion, ruta in enumerate(rutas):
        hojas, meta = leer_libro(ruta)
        for hoja_bd, datos in hojas.items():
            partes.setdefault(hoja_bd, []).append(datos)
        for identificador, (hoja_origen, codigo, nombre) in meta.items():
            metadatos[identificador] = (hoja_origen, codigo, nombre, ruta.name)
        if posicion == len(rutas) - 1:
            vigentes = set(meta)
        del hojas, meta
        gc.collect()

    hojas_salida: dict[str, pd.DataFrame] = {}
    for hoja_bd, lista in partes.items():
        hojas_salida[hoja_bd] = unir_anios(lista)
    partes.clear()

    inventario: list[dict[str, object]] = []
    for identificador, (hoja_origen, codigo, nombre, archivo) in metadatos.items():
        datos = hojas_salida[_nombre_hoja_bd(hoja_origen)]
        frecuencia = "D" if datos["fecha"].dt.day.nunique() > 1 else "M"
        fechas_serie = datos.loc[datos[codigo].notna(), "fecha"]
        estado = "VIGENTE" if identificador in vigentes else "DISCONTINUADA"
        inventario.append(_inventario_fila(identificador, hoja_origen, codigo, nombre,
                                           frecuencia, archivo, fechas_serie, estado))
    resultado = pd.DataFrame(inventario)
    if resultado[["Código fuente", "ID"]].duplicated().any():
        raise ValueError("Se generaron identidades duplicadas")
    return hojas_salida, resultado


def procesar(descargar: bool = True) -> dict[str, int]:
    rutas = descargar_libros() if descargar else libros_locales()
    if not rutas:
        raise FileNotFoundError(f"No hay libros XLS BCRA validos en {CARPETA_FUENTE}")
    hojas, inventario = construir_salida(rutas)
    from scrapers.scraper_IED import guardar_datos_preservando_formato
    guardar_datos_preservando_formato(
        ARCHIVO_BD, hojas, frecuencias={nombre: "D" for nombre in hojas},
        hojas_obsoletas=set(),
    )
    from tools.generar_codificacion import generar
    generar(inventario)
    resumen = {
        "libros": len(rutas), "series": len(inventario), "hojas": len(hojas),
        "vigentes": int(inventario["Estado"].eq("VIGENTE").sum()),
    }
    print(f"BCRA tasas y depositos terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar(descargar=True)


if __name__ == "__main__":
    ejecutar()
