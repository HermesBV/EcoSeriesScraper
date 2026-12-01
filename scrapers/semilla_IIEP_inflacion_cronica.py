"""Inflaciones crónicas y programas de estabilización (IIEP): semilla, caso b de ``docs/semillas.md``.

Dos catálogos que no son series de tiempo:

* **Programas**: los 46 programas de estabilización de 13 países de América Latina, 1970–2020, de la
  Tabla 1 de Palazzo, Rapetti y Waldman (2025), con el resultado de la Tabla 2 (estabilización
  duradera, transitoria o fracaso) y el ancla de la nota 10 (cambiaria u otra).
* **Brotes**: 286 brotes de inflación alta en 105 países, 1961–2022, de la planilla de los autores, con
  el criterio de Waldman (2024); el documento de 2024 cuenta 332 brotes en 125 países, así que parece otra
  versión del catálogo. Cada fila es el mes en que un país que venía con al menos 18 meses de inflación
  interanual menor a 20 % llega al 20 %. ``cronica`` describe el episodio que empieza: 1 si la inflación
  se quedó por encima del 20 %, con idas y vueltas, más de 24 meses; 0 si volvió antes a inflación baja y
  vacío si no se pudo clasificar (empezó tarde o faltan datos). No es el «crónico» del artículo, que describe al país (inflación promedio de los dos
  años previos mayor a 20 %).

Los crudos (``Inflaciones crónicas.xlsx`` de los autores y ``programas.csv``, la transcripción de las
tablas 1 y 2) van a ``semillas/iiep-inflacion-cronica/`` y no se versionan. ``armar`` los valida y
escribe ``scrapers/eventos/inflacion_cronica.json``, que sí se versiona y es lo que se publica:

    python -m scrapers.semilla_IIEP_inflacion_cronica armar
    python -m scrapers.semilla_IIEP_inflacion_cronica cargar --paso Hermes

``cargar`` comprueba que los crudos den el mismo JSON y escribe, en una sola pasada por ``BD.xlsx``,
la hoja anual ``IIEP Brotes inflacion A`` (brotes que empiezan cada año: total, crónicos y no
crónicos; sus tres series van al índice) y las hojas de eventos ``IIEP Inflacion programas`` e
``IIEP Inflacion brotes`` (sin series en el índice), que muestra SeriesMacro. Registra los dos crudos
en ``semillas/registro.json``. ``main.py`` no lo corre: se recarga cuando los autores revisan el
catálogo.

Las hojas de eventos tienen una fila por programa o brote. La base une las fechas repetidas de una
hoja, y hay meses con dos programas (1990-08) o hasta siete brotes (1994-02): por eso ``fecha`` es el
primer día del mes más un ordinal (1990-08-01, 1990-08-02) y el mes verdadero está en la columna
``Mes``.
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import pandas as pd

CODIGO: str = "iiep-inflacion-cronica"
HOJA: str = "IIEP Brotes inflacion A"
HOJA_PROGRAMAS: str = "IIEP Inflacion programas"
HOJA_BROTES: str = "IIEP Inflacion brotes"
FRECUENCIA: str = "A"
ARCHIVO: str = "Inflaciones crónicas.xlsx"
ARCHIVO_PROGRAMAS: str = "programas.csv"
EVENTOS: Path = Path(__file__).resolve().parent / "eventos" / "inflacion_cronica.json"

AUTORES: str = "Gabriel Palazzo, Martín Rapetti y Joaquín Waldman"
ARTICULO: str = (
    "Palazzo, G., Rapetti, M. y Waldman, J. (2025). «Stabilization programs in chronic-inflation countries: "
    "evidence from Latin America». Oxford Development Studies, 53(4), 407–441. "
    "https://doi.org/10.1080/13600818.2025.2544259"
)
CATALOGO: str = (
    "Waldman, J. (2024). «Chronic inflation and the costs of not addressing an upsurge in time». Anales de la LIX "
    "Reunión Anual de la AAEP, N.º 4771. https://aaep.org.ar/works/works2024/4771.pdf"
)
VERSION_ABIERTA: str = "https://mpra.ub.uni-muenchen.de/123716/"

RESULTADOS: dict[str, str] = {"duradera": "Duradera", "transitoria": "Transitoria", "fracaso": "Fracaso"}
ANCLAS: dict[str, str] = {"cambiaria": "Cambiaria", "otra": "Otra"}
CLASES_BROTE: dict[int | None, str] = {1: "Crónico", 0: "No crónico", None: "Sin clasificar"}
# Programas cuya ancla no da el paper y se dedujo: Bolivia 1985 (Tabla 7) y Nicaragua 1988 (p. 24, Tabla A.1).
ANCLA_INFERIDA: frozenset[int] = frozenset({16, 17, 35, 36})
LATAM: str = "América Latina y el Caribe"

# Conteos del artículo (tablas 1, 2 y 7, nota 10) y de la planilla: ``armar`` frena si no dan.
CONTEOS: dict[str, int] = {
    "programas": 46, "paises_programas": 13, "duradera": 12, "transitoria": 8, "fracaso": 26,
    "cambiaria": 29, "otra": 17, "brotes": 286, "paises_brotes": 105, "cronicos": 101, "no_cronicos": 181,
    "sin_clasificar": 4,
}

COLUMNAS: dict[str, str] = {
    "total": "Brotes de inflación alta",
    "cronicos": "Brotes crónicos",
    "no_cronicos": "Brotes no crónicos",
}

# Nombre en la planilla -> (ISO3, nombre en castellano, región del Banco Mundial en castellano).
PAISES: dict[str, tuple[str, str, str]] = {
    'Afghanistan': ('AFG', 'Afganistán', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Albania': ('ALB', 'Albania', 'Europa y Asia central'),
    'Algeria': ('DZA', 'Argelia', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Angola': ('AGO', 'Angola', 'África subsahariana'),
    'Argentina': ('ARG', 'Argentina', 'América Latina y el Caribe'),
    'Azerbaijan': ('AZE', 'Azerbaiyán', 'Europa y Asia central'),
    'Belarus': ('BLR', 'Bielorrusia', 'Europa y Asia central'),
    'Benin': ('BEN', 'Benín', 'África subsahariana'),
    'Bolivia': ('BOL', 'Bolivia', 'América Latina y el Caribe'),
    'Brazil': ('BRA', 'Brasil', 'América Latina y el Caribe'),
    'Burkina Faso': ('BFA', 'Burkina Faso', 'África subsahariana'),
    'Burundi': ('BDI', 'Burundi', 'África subsahariana'),
    'Cambodia': ('KHM', 'Camboya', 'Asia oriental y el Pacífico'),
    'Cameroon': ('CMR', 'Camerún', 'África subsahariana'),
    'Central African Republic': ('CAF', 'República Centroafricana', 'África subsahariana'),
    'Chad': ('TCD', 'Chad', 'África subsahariana'),
    'Chile': ('CHL', 'Chile', 'América Latina y el Caribe'),
    'China': ('CHN', 'China', 'Asia oriental y el Pacífico'),
    'Colombia': ('COL', 'Colombia', 'América Latina y el Caribe'),
    'Congo': ('COG', 'República del Congo', 'África subsahariana'),
    'Congo Democratic Republic': ('COD', 'República Democrática del Congo', 'África subsahariana'),
    'Costa Rica': ('CRI', 'Costa Rica', 'América Latina y el Caribe'),
    "Cote d'Ivoire": ('CIV', 'Costa de Marfil', 'África subsahariana'),
    'Dominican Republic': ('DOM', 'República Dominicana', 'América Latina y el Caribe'),
    'Ecuador': ('ECU', 'Ecuador', 'América Latina y el Caribe'),
    'Egypt': ('EGY', 'Egipto', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'El Salvador': ('SLV', 'El Salvador', 'América Latina y el Caribe'),
    'Estonia': ('EST', 'Estonia', 'Europa y Asia central'),
    'Eswatini': ('SWZ', 'Esuatini', 'África subsahariana'),
    'Ethiopia': ('ETH', 'Etiopía', 'África subsahariana'),
    'Gabon': ('GAB', 'Gabón', 'África subsahariana'),
    'Gambia': ('GMB', 'Gambia', 'África subsahariana'),
    'Georgia': ('GEO', 'Georgia', 'Europa y Asia central'),
    'Ghana': ('GHA', 'Ghana', 'África subsahariana'),
    'Greece': ('GRC', 'Grecia', 'Europa y Asia central'),
    'Guatemala': ('GTM', 'Guatemala', 'América Latina y el Caribe'),
    'Guinea': ('GIN', 'Guinea', 'África subsahariana'),
    'Haiti': ('HTI', 'Haití', 'América Latina y el Caribe'),
    'Honduras': ('HND', 'Honduras', 'América Latina y el Caribe'),
    'Hungary': ('HUN', 'Hungría', 'Europa y Asia central'),
    'India': ('IND', 'India', 'Asia meridional'),
    'Indonesia': ('IDN', 'Indonesia', 'Asia oriental y el Pacífico'),
    'Iran': ('IRN', 'Irán', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Ireland': ('IRL', 'Irlanda', 'Europa y Asia central'),
    'Israel': ('ISR', 'Israel', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Italy': ('ITA', 'Italia', 'Europa y Asia central'),
    'Jamaica': ('JAM', 'Jamaica', 'América Latina y el Caribe'),
    'Japan': ('JPN', 'Japón', 'Asia oriental y el Pacífico'),
    'Jordan': ('JOR', 'Jordania', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Kazakhstan': ('KAZ', 'Kazajistán', 'Europa y Asia central'),
    'Kenya': ('KEN', 'Kenia', 'África subsahariana'),
    'Kyrgyz Republic': ('KGZ', 'Kirguistán', 'Europa y Asia central'),
    'Laos': ('LAO', 'Laos', 'Asia oriental y el Pacífico'),
    'Latvia': ('LVA', 'Letonia', 'Europa y Asia central'),
    'Lebanon': ('LBN', 'Líbano', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Liberia': ('LBR', 'Liberia', 'África subsahariana'),
    'Libya': ('LBY', 'Libia', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Lithuania': ('LTU', 'Lituania', 'Europa y Asia central'),
    'Madagascar': ('MDG', 'Madagascar', 'África subsahariana'),
    'Malawi': ('MWI', 'Malaui', 'África subsahariana'),
    'Malaysia': ('MYS', 'Malasia', 'Asia oriental y el Pacífico'),
    'Mali': ('MLI', 'Malí', 'África subsahariana'),
    'Mauritania': ('MRT', 'Mauritania', 'África subsahariana'),
    'Mexico': ('MEX', 'México', 'América Latina y el Caribe'),
    'Moldova': ('MDA', 'Moldavia', 'Europa y Asia central'),
    'Mongolia': ('MNG', 'Mongolia', 'Asia oriental y el Pacífico'),
    'Morocco': ('MAR', 'Marruecos', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Mozambique': ('MOZ', 'Mozambique', 'África subsahariana'),
    'Myanmar': ('MMR', 'Myanmar', 'Asia oriental y el Pacífico'),
    'Nepal': ('NPL', 'Nepal', 'Asia meridional'),
    'Nicaragua': ('NIC', 'Nicaragua', 'América Latina y el Caribe'),
    'Niger': ('NER', 'Níger', 'África subsahariana'),
    'Nigeria': ('NGA', 'Nigeria', 'África subsahariana'),
    'Pakistan': ('PAK', 'Pakistán', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Paraguay': ('PRY', 'Paraguay', 'América Latina y el Caribe'),
    'Peru': ('PER', 'Perú', 'América Latina y el Caribe'),
    'Philippines': ('PHL', 'Filipinas', 'Asia oriental y el Pacífico'),
    'Portugal': ('PRT', 'Portugal', 'Europa y Asia central'),
    'Russia': ('RUS', 'Rusia', 'Europa y Asia central'),
    'Rwanda': ('RWA', 'Ruanda', 'África subsahariana'),
    'Senegal': ('SEN', 'Senegal', 'África subsahariana'),
    'Sierra Leone': ('SLE', 'Sierra Leona', 'África subsahariana'),
    'Singapore': ('SGP', 'Singapur', 'Asia oriental y el Pacífico'),
    'South Africa': ('ZAF', 'Sudáfrica', 'África subsahariana'),
    'South Korea': ('KOR', 'Corea del Sur', 'Asia oriental y el Pacífico'),
    'South Sudan': ('SSD', 'Sudán del Sur', 'África subsahariana'),
    'Spain': ('ESP', 'España', 'Europa y Asia central'),
    'Sri Lanka': ('LKA', 'Sri Lanka', 'Asia meridional'),
    'Sudan': ('SDN', 'Sudán', 'África subsahariana'),
    'Syria': ('SYR', 'Siria', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Tajikistan': ('TJK', 'Tayikistán', 'Europa y Asia central'),
    'Thailand': ('THA', 'Tailandia', 'Asia oriental y el Pacífico'),
    'Togo': ('TGO', 'Togo', 'África subsahariana'),
    'Trinidad and Tobago': ('TTO', 'Trinidad y Tobago', 'América Latina y el Caribe'),
    'Türkiye, Rep of': ('TUR', 'Turquía', 'Europa y Asia central'),
    'Uganda': ('UGA', 'Uganda', 'África subsahariana'),
    'Ukraine': ('UKR', 'Ucrania', 'Europa y Asia central'),
    'United Kingdom': ('GBR', 'Reino Unido', 'Europa y Asia central'),
    'Uruguay': ('URY', 'Uruguay', 'América Latina y el Caribe'),
    'Uzbekistan': ('UZB', 'Uzbekistán', 'Europa y Asia central'),
    'Venezuela': ('VEN', 'Venezuela', 'América Latina y el Caribe'),
    'Vietnam': ('VNM', 'Vietnam', 'Asia oriental y el Pacífico'),
    'Yemen': ('YEM', 'Yemen', 'Oriente Medio, Norte de África, Afganistán y Pakistán'),
    'Zambia': ('ZMB', 'Zambia', 'África subsahariana'),
    'Zimbabwe': ('ZWE', 'Zimbabue', 'África subsahariana'),
}


def _mes(valor: object) -> str:
    """Fecha de la planilla (día 1) o texto «AAAA-MM» -> «AAAA-MM»."""
    if isinstance(valor, datetime):
        if valor.day != 1:
            raise ValueError(f"Fecha que no es inicio de mes: {valor}")
        return f"{valor.year:04d}-{valor.month:02d}"
    texto = str(valor).strip()
    pd.Period(texto, freq="M")
    if len(texto) != 7:
        raise ValueError(f"Mes con formato distinto de AAAA-MM: {texto!r}")
    return texto


def leerBrotes(ruta: Path) -> list[dict]:
    """La planilla de los autores (fecha, pais, cronica) con país en castellano, ISO3 y región."""
    from openpyxl import load_workbook
    libro = load_workbook(ruta, read_only=True, data_only=True)
    try:
        filas = list(libro.worksheets[0].iter_rows(values_only=True))
    finally:
        libro.close()
    encabezado = [str(c).strip().casefold() if c is not None else "" for c in filas[0][:3]]
    if encabezado != ["fecha", "pais", "cronica"]:
        raise ValueError(f"La planilla no tiene las columnas fecha, pais, cronica: {filas[0]}")
    brotes: list[dict] = []
    for numero, (fecha, pais, cronica, *_) in enumerate(filas[1:], 2):
        if fecha is None and pais is None:
            continue
        original = str(pais).strip()
        if original not in PAISES:
            raise ValueError(f"Fila {numero}: país sin traducir en PAISES: {original!r}")
        if cronica not in (0, 1, None):
            raise ValueError(f"Fila {numero}: cronica debe ser 0, 1 o vacía, no {cronica!r}")
        iso3, nombre, region = PAISES[original]
        brotes.append({"fecha": _mes(fecha), "pais": nombre, "pais_original": original, "iso3": iso3,
                       "region": region, "latam": int(region == LATAM),
                       "cronica": None if cronica is None else int(cronica)})
    return sorted(brotes, key=lambda b: (b["fecha"], b["pais"]))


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
    programas, brotes = datos["programas"], datos["brotes"]
    resultados = Counter(p["resultado"] for p in programas)
    anclas = Counter(p["ancla"] for p in programas)
    clases = Counter(b["cronica"] for b in brotes)
    return {
        "programas": len(programas), "paises_programas": len({p["iso3"] for p in programas}),
        **{r: resultados[r] for r in RESULTADOS}, **{a: anclas[a] for a in ANCLAS},
        "brotes": len(brotes), "paises_brotes": len({b["iso3"] for b in brotes}),
        "cronicos": clases[1], "no_cronicos": clases[0], "sin_clasificar": clases[None],
    }


def validar(datos: dict, esperados: dict[str, int] | None = None) -> None:
    """Frena si los conteos no son los del artículo y la planilla (``CONTEOS``), o si algo no cierra."""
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
    repetidos = [k for k, n in Counter((b["iso3"], b["fecha"]) for b in datos["brotes"]).items() if n > 1]
    if repetidos:
        raise ValueError(f"Brotes repetidos (país, mes): {repetidos}")


def armar(excel: Path, programas: Path, esperados: dict[str, int] | None = None) -> dict:
    """El JSON versionado a partir de los dos crudos, validado."""
    datos = {
        "_como_se_arma": (
            "No se edita a mano. Se arma con «python -m scrapers.semilla_IIEP_inflacion_cronica armar» desde "
            "semillas/iiep-inflacion-cronica/ (Inflaciones crónicas.xlsx de los autores y programas.csv, la "
            "transcripción de las tablas 1 y 2 con el ancla de la nota 10), que no se versionan."
        ),
        "articulo": ARTICULO, "version_abierta": VERSION_ABIERTA, "catalogo_brotes": CATALOGO,
        "fuentes": {
            "programas": (
                "Tabla 1 (programas, fecha y nombre), Tabla 2 (resultado) y nota 10 (ancla) de Palazzo, Rapetti y "
                "Waldman (2025); versión de trabajo MPRA 123716 (2025). El mes de la duradera de Bolivia 1985: "
                "Equilibra, Documento de Trabajo N.º 4 (2023), p. 14."),
            "brotes": (
                "Planilla de los autores, con el criterio de Waldman (2024). País en castellano e ISO3 propios; región: "
                "clasificación actual del Banco Mundial."),
        },
        "_interno": (
            "«notas» e «inferidos» son anotaciones de trabajo: no se publican (ni en la base, ni en el índice, ni en "
            "SeriesMacro, ni en el JSON de build_data)."
        ),
        # Mismo texto que las notas del catálogo de la v2. Internas: ver «_interno».
        "notas": [
            ("Bolivia 1985 tiene dos programas. La duradera es la de septiembre, la Nueva Política Económica "
             "(Equilibra, Documento de Trabajo N.º 4, 2023, p. 14); la de febrero es un fracaso. El ancla se dedujo de "
             "la Tabla 7, que pide cuatro duraderas con otra ancla: otra para septiembre y cambiaria para febrero "
             "(inferida)."),
            ("Nicaragua 1988 tiene dos programas, los dos fracasos. El paper cuenta uno de ellos con otra ancla sin dar "
             "el mes; se asigna al de febrero, el de la Ley N.º 306/1988 de conversión monetaria (Tabla A.1), y "
             "cambiaria al de junio (inferida)."),
            ("«Crónica» no significa lo mismo en las dos tablas: en el paper, un país tiene inflación crónica si su "
             "inflación interanual promedió más de 20 % en los dos años previos; en la planilla de brotes, un brote es "
             "crónico si la inflación se quedó por encima del 20 %, con idas y vueltas, más de 24 meses."),
            ("Un brote se cuenta sólo cuando el país viene de inflación baja: los que ya tenían inflación alta (como "
             "Argentina en los ochenta) no suman brotes nuevos mientras no bajen del 20 % por 18 meses."),
            ("La planilla tiene 286 brotes en 105 países (1961–2022); el documento de Waldman (2024) cuenta 332 en 125 "
             "países hasta 2024, así que la planilla parece otra versión del catálogo."),
        ],
        "inferidos": {"ancla": sorted(ANCLA_INFERIDA)},
        "programas": leerProgramas(programas),
        "brotes": leerBrotes(excel),
    }
    validar(datos, esperados)
    datos["conteos"] = contar(datos)
    return datos


def leer_eventos(ruta: Path | None = None, esperados: dict[str, int] | None = None) -> dict:
    datos = json.loads((ruta or EVENTOS).read_text(encoding="utf-8"))
    validar(datos, esperados)
    return datos


def escribir(datos: dict, ruta: Path | None = None) -> None:
    ruta = ruta or EVENTOS
    ruta.parent.mkdir(parents=True, exist_ok=True)
    # Una fila por programa o brote: el diff de una revisión de los autores se lee renglón por renglón.
    partes = []
    for clave, valor in datos.items():
        if isinstance(valor, list) and valor and isinstance(valor[0], dict):
            filas = ",\n".join(f"  {json.dumps(v, ensure_ascii=False)}" for v in valor)
            partes.append(f" {json.dumps(clave)}: [\n{filas}\n ]")
        else:
            texto = json.dumps(valor, ensure_ascii=False, indent=1).replace("\n", "\n ")
            partes.append(f" {json.dumps(clave)}: {texto}")
    temporal = ruta.with_suffix(".tmp")
    temporal.write_text("{\n" + ",\n".join(partes) + "\n}\n", encoding="utf-8")
    temporal.replace(ruta)


def brotes_por_anio(brotes: list[dict]) -> pd.DataFrame:
    """Brotes que empiezan cada año, del primero al último; los años sin brotes valen 0."""
    anios = [int(b["fecha"][:4]) for b in brotes]
    filas = []
    for anio in range(min(anios), max(anios) + 1):
        del_anio = [b for b, a in zip(brotes, anios) if a == anio]
        filas.append({
            "fecha": pd.Timestamp(anio, 1, 1),
            COLUMNAS["total"]: float(len(del_anio)),
            COLUMNAS["cronicos"]: float(sum(b["cronica"] == 1 for b in del_anio)),
            COLUMNAS["no_cronicos"]: float(sum(b["cronica"] == 0 for b in del_anio)),
        })
    return pd.DataFrame(filas)


def _fecha_ordinal(meses: list[str]) -> list[pd.Timestamp]:
    """Primer día del mes más un ordinal, para que la base no una dos filas del mismo mes."""
    vistos: Counter = Counter()
    fechas = []
    for mes in meses:
        fechas.append(pd.Timestamp(f"{mes}-01") + pd.Timedelta(days=vistos[mes]))
        vistos[mes] += 1
    if max(vistos.values(), default=0) > 28:
        raise ValueError("Más de 28 filas en un mes: el ordinal se pasaría al mes siguiente")
    return fechas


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
    })


def tabla_brotes(datos: dict) -> pd.DataFrame:
    brotes = sorted(datos["brotes"], key=lambda b: (b["fecha"], b["pais"]))
    return pd.DataFrame({
        "fecha": _fecha_ordinal([b["fecha"] for b in brotes]),
        "Mes": [b["fecha"] for b in brotes],
        "País": [b["pais"] for b in brotes],
        "ISO3": [b["iso3"] for b in brotes],
        "País en la planilla": [b["pais_original"] for b in brotes],
        "Región": [b["region"] for b in brotes],
        "América Latina": ["Sí" if b["latam"] else "No" for b in brotes],
        "Clasificación": [CLASES_BROTE[b["cronica"]] for b in brotes],
    })


def leer(ruta: Path) -> pd.DataFrame:
    """Lo que publica la semilla en su hoja anual. Frena si los crudos ya no dan el JSON versionado."""
    nuevo = armar(ruta, ruta.with_name(ARCHIVO_PROGRAMAS))
    versionado = leer_eventos()
    for clave in ("programas", "brotes"):
        if nuevo[clave] != versionado[clave]:
            raise ValueError(f"Los crudos no dan los {clave} de {EVENTOS.name}: correr «armar» y revisar el cambio")
    return brotes_por_anio(versionado["brotes"])


def filas_indice(datos: pd.DataFrame) -> pd.DataFrame:
    comun = (
        " Un brote es el mes en que un país que venía con al menos 18 meses de inflación interanual menor a 20 % "
        "llega al 20 %; es crónico si la inflación se quedó por encima del 20 %, con idas y vueltas, más de 24 meses. "
        "Se cuenta en el año en que empieza. Planilla de los autores, con el criterio de Waldman (2024)."
    )
    definiciones = {
        "total": ("brotes-inflacion-alta-a", "Brotes de inflación alta que empiezan en el año, en el mundo",
                  "Todos los brotes, incluidos los 4 sin clasificar."),
        "cronicos": ("brotes-inflacion-alta-cronicos-a", "Brotes de inflación alta crónicos que empiezan en el año",
                     "Brotes cuyo episodio de inflación alta se volvió crónico."),
        "no_cronicos": ("brotes-inflacion-alta-no-cronicos-a",
                        "Brotes de inflación alta no crónicos que empiezan en el año",
                        "Brotes que volvieron a inflación baja en menos de 3,5 años."),
    }
    filas = []
    for clave, (id_serie, nombre, descripcion) in definiciones.items():
        valores = datos[["fecha", COLUMNAS[clave]]].dropna()
        filas.append({
            "ID": id_serie, "Código fuente": CODIGO, "Nombre serie": nombre, "Variable": id_serie.removesuffix("-a"),
            "Unidad": "Cantidad de brotes", "Valoración": "No aplica", "Descripción": descripcion + comun,
            "Frecuencia": "A", "Pestaña BD": HOJA, "Columna BD": COLUMNAS[clave], "Archivo origen": ARCHIVO,
            "Hoja origen": "Sheet1", "Origen": "Instituto Interdisciplinario de Economía Política (IIEP-UBA-CONICET)",
            "Fuente": f"{CATALOGO} Usado en {ARTICULO}", "Catálogo ID": "iiep-series-macro",
            "Dataset ID": "inflaciones-cronicas", "Título dataset": "Inflaciones crónicas y programas de estabilización",
            "Tema dataset": "Precios", "Responsable dataset": f"IIEP-UBA-CONICET ({AUTORES})",
            "Fuente de valores": "Planilla de brotes de los autores (semilla); conteo por año de inicio",
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "CERRADA",
            "Institución": "IIEP", "Área": "Brotes de inflación alta", "Tema": "Precios",
        })
    return pd.DataFrame(filas)


def cargar(paso: str, archivo: Path | None = None, ruta_bd: Path | None = None) -> list[dict]:
    """Escribe la hoja anual, sus series y las dos hojas de eventos en una sola pasada, y registra los crudos."""
    from scrapers.scraper_IED import SOLO_FECHAS_DE_LA_FUENTE, guardar_datos_preservando_formato
    from tools import lote, semillas
    from tools.generar_codificacion import generar
    archivo = archivo or semillas.ruta(CODIGO, ARCHIVO)
    if not archivo.is_file():
        raise FileNotFoundError(f"No está la semilla: {archivo}")
    datos = leer(archivo)
    eventos = leer_eventos()
    hojas = {HOJA: datos, HOJA_PROGRAMAS: tabla_programas(eventos), HOJA_BROTES: tabla_brotes(eventos)}
    for tabla in hojas.values():
        tabla.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    with lote.abrir():
        guardar_datos_preservando_formato(ruta_bd or semillas.ARCHIVO_BD, hojas,
                                          {HOJA: FRECUENCIA, HOJA_PROGRAMAS: "D", HOJA_BROTES: "D"}, set(hojas))
        generar(filas_indice(datos))
    columnas = [c for c in datos.columns if c != "fecha"]
    entradas = [
        semillas.entrada_registro(CODIGO, archivo, HOJA, columnas, datos, paso, "b",
                                  "También llena las hojas IIEP Inflacion brotes y IIEP Inflacion programas."),
    ]
    programas = archivo.with_name(ARCHIVO_PROGRAMAS)
    tabla = hojas[HOJA_PROGRAMAS].assign(fecha=pd.to_datetime(hojas[HOJA_PROGRAMAS]["Mes"]))
    entradas.append(semillas.entrada_registro(
        CODIGO, programas, HOJA_PROGRAMAS, ["Programa", "Resultado", "Ancla"], tabla, paso, "b",
        "Transcripción de las tablas 1 y 2 del artículo, con el ancla de la nota 10."))
    for entrada in entradas:
        semillas.registrar(entrada)
    return entradas


def main(argv: list[str] | None = None) -> None:
    from tools import semillas
    parser = argparse.ArgumentParser(description="Inflaciones crónicas y programas de estabilización (semilla IIEP)")
    ordenes = parser.add_subparsers(dest="orden", required=True)
    orden = ordenes.add_parser("armar", help="arma scrapers/eventos/inflacion_cronica.json desde los crudos")
    orden.add_argument("--excel", type=Path, default=semillas.ruta(CODIGO, ARCHIVO))
    orden.add_argument("--programas", type=Path, default=semillas.ruta(CODIGO, ARCHIVO_PROGRAMAS))
    orden = ordenes.add_parser("cargar", help="carga la hoja anual y las de eventos en BD.xlsx y las registra")
    orden.add_argument("--paso", required=True, help="quién pasó los archivos")
    orden.add_argument("--archivo", type=Path, help=f"otra ruta que semillas/{CODIGO}/{ARCHIVO}")
    args = parser.parse_args(argv)
    if args.orden == "armar":
        datos = armar(args.excel, args.programas)
        escribir(datos)
        print(f"Escrito {EVENTOS}: {datos['conteos']}")
    else:
        print(json.dumps(cargar(args.paso, args.archivo), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
