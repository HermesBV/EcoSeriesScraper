"""Programas de Estabilización (IIEP): semilla, caso b de ``docs/semillas.md``, sólo eventos.

Los 46 programas de estabilización de 13 países de América Latina, 1970–2020, de la Tabla 1 de Palazzo,
Rapetti y Waldman (2025), con el resultado de la Tabla 2 (estabilización duradera, transitoria o fracaso)
y el ancla de la nota 10 (cambiaria u otra).

El crudo (``programas.csv``, la transcripción de las tablas 1 y 2 con el ancla de la nota 10) va a
``semillas/iiep-programas-estabilizacion/`` y no se versiona. ``armar`` lo valida y escribe
``scrapers/eventos/programas_estabilizacion.json``, versionado:

    python -m scrapers.semilla_IIEP_programas_estabilizacion armar
    python -m scrapers.semilla_IIEP_programas_estabilizacion cargar --paso Hermes

``cargar`` comprueba que el crudo dé el mismo JSON, escribe la hoja de eventos
``IIEP Programas estabilizacion`` (sin series en el índice), que muestra SeriesMacro junto con la
inflación anual del Banco Mundial (``scraper_BM_inflacion_anual.py``), y registra el crudo. Si la base
todavía tiene la hoja anterior ``IIEP Inflacion programas`` (cuando los programas iban con el catálogo de
brotes), la quita. ``main.py`` no lo corre.

El paper identifica los programas de Bolivia 1985 y Nicaragua 1988 sólo por el año; la asignación del
resultado y el ancla a cada mes es de Series Macro, consistente con sus tablas 2, 3 y 7 (``NOTA_MESES``).
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

import pandas as pd

from scrapers.semilla_IIEP_inflacion_cronica import _fecha_ordinal, _mes, _nota_fecha, _orden_en_mes, escribir

CODIGO: str = "iiep-programas-estabilizacion"
HOJA: str = "IIEP Programas estabilizacion"
HOJA_ANTERIOR: str = "IIEP Inflacion programas"
CODIGO_ANTERIOR: str = "iiep-inflacion-cronica"
ARCHIVO: str = "programas.csv"
EVENTOS: Path = Path(__file__).resolve().parent / "eventos" / "programas_estabilizacion.json"

AUTORES: str = "Gabriel Palazzo, Martín Rapetti y Joaquín Waldman"
ARTICULO: str = (
    "Palazzo, G., Rapetti, M. y Waldman, J. (2025). «Stabilization programs in chronic-inflation countries: "
    "evidence from Latin America». Oxford Development Studies, 53(4), 407–441. "
    "https://doi.org/10.1080/13600818.2025.2544259"
)
VERSION_ABIERTA: str = "https://mpra.ub.uni-muenchen.de/123716/"

RESULTADOS: dict[str, str] = {"duradera": "Duradera", "transitoria": "Transitoria", "fracaso": "Fracaso"}
ANCLAS: dict[str, str] = {"cambiaria": "Cambiaria", "otra": "Otra"}
NOTA_MESES: str = (
    "El paper identifica los programas de Bolivia 1985 y Nicaragua 1988 sólo por el año; la asignación del resultado "
    "y el ancla a cada mes es de Series Macro, consistente con sus tablas 2, 3 y 7."
)

# Conteos del artículo (tablas 1, 2 y 7, nota 10): ``armar`` frena si no dan.
CONTEOS: dict[str, int] = {"programas": 46, "paises_programas": 13, "duradera": 12, "transitoria": 8, "fracaso": 26,
                           "cambiaria": 29, "otra": 17}


def leerProgramas(ruta: Path) -> list[dict]:
    """La transcripción de las tablas 1 y 2: n, pais, iso3, fecha, nombre, resultado, ancla."""
    with ruta.open(encoding="utf-8", newline="") as archivo:
        filas = list(csv.DictReader(archivo))
    faltan = {"n", "pais", "iso3", "fecha", "nombre", "resultado", "ancla"} - set(filas[0] if filas else {})
    if faltan:
        raise ValueError(f"A {ruta.name} le faltan las columnas {sorted(faltan)}")
    programas: list[dict] = []
    for fila in filas:
        resultado, ancla = fila["resultado"].strip(), fila["ancla"].strip()
        if resultado not in RESULTADOS:
            raise ValueError(f"Programa {fila['n']}: resultado desconocido {resultado!r}")
        if ancla and ancla not in ANCLAS:
            raise ValueError(f"Programa {fila['n']}: ancla desconocida {ancla!r}")
        programas.append({"n": int(fila["n"]), "pais": fila["pais"].strip(), "iso3": fila["iso3"].strip(),
                          "fecha": _mes(fila["fecha"]), "nombre": fila["nombre"].strip() or None,
                          "resultado": resultado, "ancla": ancla or None})
    return sorted(programas, key=lambda p: p["n"])


def contar(datos: dict) -> dict[str, int]:
    programas = datos["programas"]
    resultados = Counter(p["resultado"] for p in programas)
    anclas = Counter(p["ancla"] for p in programas)
    return {"programas": len(programas), "paises_programas": len({p["iso3"] for p in programas}),
            **{r: resultados[r] for r in RESULTADOS}, **{a: anclas[a] for a in ANCLAS}}


def validar(datos: dict, esperados: dict[str, int] | None = None) -> None:
    """Frena si los conteos no son los del artículo (``CONTEOS``) o si algo no cierra."""
    conteos = contar(datos)
    esperados = CONTEOS if esperados is None else esperados
    distintos = {clave: (conteos[clave], valor) for clave, valor in esperados.items() if conteos[clave] != valor}
    if distintos:
        raise ValueError(f"Los conteos no coinciden (obtenido, esperado): {distintos}")
    programas = datos["programas"]
    if [p["n"] for p in programas] != list(range(1, len(programas) + 1)):
        raise ValueError("Los programas tienen que numerarse 1..46 sin saltos")
    por_pais: dict[str, list[dict]] = {}
    for programa in programas:
        por_pais.setdefault(programa["iso3"], []).append(programa)
    for iso3, lista in por_pais.items():
        fechas = [p["fecha"] for p in lista]
        if fechas != sorted(fechas):
            raise ValueError(f"Los programas de {iso3} no están en orden de fecha")
        duraderas = sum(p["resultado"] == "duradera" for p in lista)
        if duraderas > 1:
            raise ValueError(f"{iso3} tiene {duraderas} estabilizaciones duraderas; el artículo da una por país")


def armar(programas: Path, esperados: dict[str, int] | None = None) -> dict:
    """El JSON versionado a partir de la transcripción, validado."""
    datos = {
        "_como_se_arma": (
            "No se edita a mano. Se arma con «python -m scrapers.semilla_IIEP_programas_estabilizacion armar» desde "
            "semillas/iiep-programas-estabilizacion/programas.csv (la transcripción de las tablas 1 y 2 con el ancla "
            "de la nota 10), que no se versiona."
        ),
        "articulo": ARTICULO, "version_abierta": VERSION_ABIERTA,
        "fuentes": {
            "programas": (
                "Tabla 1 (programas, fecha y nombre), Tabla 2 (resultado) y nota 10 (ancla) de Palazzo, Rapetti y "
                "Waldman (2025); versión de trabajo MPRA 123716 (2025). El mes de la duradera de Bolivia 1985: "
                "Equilibra, Documento de Trabajo N.º 4 (2023), p. 14."),
        },
        "nota_meses": NOTA_MESES,
        "programas": leerProgramas(programas),
    }
    validar(datos, esperados)
    datos["conteos"] = contar(datos)
    return datos


def leer_eventos(ruta: Path | None = None, esperados: dict[str, int] | None = None) -> dict:
    datos = json.loads((ruta or EVENTOS).read_text(encoding="utf-8"))
    validar(datos, esperados)
    return datos


def tabla_programas(datos: dict) -> pd.DataFrame:
    programas = sorted(datos["programas"], key=lambda p: (p["fecha"], p["n"]))
    return pd.DataFrame({
        "fecha": _fecha_ordinal([p["fecha"] for p in programas]),
        "Mes": [p["fecha"] for p in programas],
        "N.º": [p["n"] for p in programas],
        "País": [p["pais"] for p in programas],
        "ISO3": [p["iso3"] for p in programas],
        "Programa": [p["nombre"] or "" for p in programas],
        "Resultado": [RESULTADOS[p["resultado"]] for p in programas],
        "Ancla": [ANCLAS.get(p["ancla"], "") for p in programas],
        "Orden en el mes": _orden_en_mes([p["fecha"] for p in programas]),
        "Nota": _nota_fecha(len(programas)),
    })


def quitar_hojas(ruta: Path, nombres: set[str]) -> list[str]:
    """Quita hojas de ``BD.xlsx`` sin cargar el libro: lo copia hoja por hoja (modo secuencial) salvo ``nombres``.

    Devuelve las que quitó. Para cuando una hoja pasa a otro código (la de programas, que antes iba con
    ``iiep-inflacion-cronica``): ``guardar_datos_preservando_formato`` nunca borra hojas.
    """
    from openpyxl import Workbook, load_workbook
    from scrapers.scraper_IED import _copiar_hoja, reemplazar_con_reintentos
    origen = load_workbook(ruta, read_only=True, data_only=True)
    quitadas = [n for n in origen.sheetnames if n in nombres]
    if not quitadas:
        origen.close()
        return []
    destino = Workbook(write_only=True)
    temporal = ruta.with_name(f"{ruta.stem}.actualizacion{ruta.suffix}")
    try:
        try:
            for nombre in origen.sheetnames:
                if nombre not in nombres:
                    _copiar_hoja(destino, origen[nombre])
            destino.save(temporal)
        finally:
            origen.close()
        reemplazar_con_reintentos(temporal, ruta)
    except Exception:
        temporal.unlink(missing_ok=True)
        raise
    return quitadas


def leer(ruta: Path) -> pd.DataFrame:
    """La hoja de eventos. Frena si el crudo ya no da el JSON versionado."""
    nuevo = armar(ruta)
    versionado = leer_eventos()
    if nuevo["programas"] != versionado["programas"]:
        raise ValueError(f"El crudo no da los programas de {EVENTOS.name}: correr «armar» y revisar el cambio")
    return tabla_programas(versionado)


def cargar(paso: str, archivo: Path | None = None, ruta_bd: Path | None = None) -> dict:
    """Escribe la hoja de eventos, quita la anterior y registra el crudo (sin series en el índice)."""
    from scrapers.scraper_IED import SOLO_FECHAS_DE_LA_FUENTE, guardar_datos_preservando_formato
    from tools import semillas
    archivo = archivo or semillas.ruta(CODIGO, ARCHIVO)
    if not archivo.is_file():
        raise FileNotFoundError(f"No está la semilla: {archivo}")
    tabla = leer(archivo)
    tabla.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    ruta_bd = ruta_bd or semillas.ARCHIVO_BD
    guardar_datos_preservando_formato(ruta_bd, {HOJA: tabla}, {HOJA: "D"}, {HOJA})
    quitadas = quitar_hojas(ruta_bd, {HOJA_ANTERIOR})
    registro = [e for e in semillas.leer_registro()
                if not (e.get("codigo") == CODIGO_ANTERIOR and e.get("archivo") == ARCHIVO)]
    if len(registro) != len(semillas.leer_registro()):
        semillas.REGISTRO.write_text(json.dumps(registro, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    meses = tabla.assign(fecha=pd.to_datetime(tabla["Mes"]))
    entrada = semillas.entrada_registro(
        CODIGO, archivo, HOJA, ["Programa", "Resultado", "Ancla"], meses, paso, "b",
        "Transcripción de las tablas 1 y 2 del artículo, con el ancla de la nota 10.")
    semillas.registrar(entrada)
    return {**entrada, "hojas_quitadas": quitadas}


def main(argv: list[str] | None = None) -> None:
    from tools import semillas
    parser = argparse.ArgumentParser(description="Programas de Estabilización (semilla IIEP)")
    ordenes = parser.add_subparsers(dest="orden", required=True)
    orden = ordenes.add_parser("armar", help="arma scrapers/eventos/programas_estabilizacion.json desde el CSV")
    orden.add_argument("--programas", type=Path, default=semillas.ruta(CODIGO, ARCHIVO))
    orden = ordenes.add_parser("cargar", help="carga la hoja de eventos en BD.xlsx y la registra")
    orden.add_argument("--paso", required=True, help="quién pasó el archivo")
    orden.add_argument("--archivo", type=Path, help=f"otra ruta que semillas/{CODIGO}/{ARCHIVO}")
    args = parser.parse_args(argv)
    if args.orden == "armar":
        datos = armar(args.programas)
        escribir(datos, EVENTOS)
        print(f"Escrito {EVENTOS}: {datos['conteos']}")
    else:
        print(json.dumps(cargar(args.paso, args.archivo), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
