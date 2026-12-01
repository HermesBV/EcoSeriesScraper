"""Inflaciones Crónicas (IIEP): semilla, caso b de ``docs/semillas.md``.

Catálogo de brotes de inflación alta de Waldman (2026), documento de trabajo del IIEP-Baires (versión del
6 de junio de 2026): 286 brotes en 105 países, 1961–2022. Cada fila es el mes en que un país que venía con
al menos 18 meses de inflación interanual menor al 20 % llega al 20 %. ``cronica`` describe el episodio
que empieza: 1 si duró más de dos años (crónico); 0 si duró menos de dos años (el último mes que puede estar
por encima del 20 % es el 23 después del inicio) y después la inflación quedó al menos 18 meses seguidos por
debajo del 20 % (no crónico); vacío si no se pudo clasificar (Pakistán 2022, demasiado reciente; Libia 1978,
Togo 1994 y Siria 2019, por falta de datos).
``en_curso`` marca los 18 brotes que seguían abiertos a fines de 2025 (Tabla A.2 del documento: 17
crónicos y Pakistán).

El crudo (``Inflaciones crónicas.xlsx``) va a ``semillas/iiep-inflacion-cronica/`` y no se versiona.
``armar`` lo valida y escribe ``scrapers/eventos/inflacion_cronica.json``, versionado:

    python -m scrapers.semilla_IIEP_inflacion_cronica armar
    python -m scrapers.semilla_IIEP_inflacion_cronica cargar --paso Hermes

``cargar`` comprueba que el crudo dé el mismo JSON y escribe en una pasada la hoja anual
``IIEP Brotes inflacion A`` (brotes que empiezan cada año: total, crónicos y no crónicos; tres series en el
índice) y la hoja de eventos ``IIEP Inflacion brotes`` (sin series en el índice), y registra el crudo.
``main.py`` no lo corre.


La hoja de eventos tiene una fila por brote. La base une las fechas repetidas de una hoja, y hay meses con
hasta siete brotes (1994-02): por eso ``fecha`` es el primer día del mes más un ordinal y el mes verdadero
está en la columna ``Mes``. Los programas de estabilización de Palazzo, Rapetti y Waldman (2025) son otro
indicador: ``semilla_IIEP_programas_estabilizacion.py``.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import pandas as pd

CODIGO: str = "iiep-inflacion-cronica"
HOJA: str = "IIEP Brotes inflacion A"
HOJA_BROTES: str = "IIEP Inflacion brotes"
FRECUENCIA: str = "A"
ARCHIVO: str = "Inflaciones crónicas.xlsx"
EVENTOS: Path = Path(__file__).resolve().parent / "eventos" / "inflacion_cronica.json"

AUTOR: str = "Joaquín Waldman"
CITA: str = (
    "Waldman, J. (2026). «Chronic inflation and the costs of not addressing an upsurge in time». Documento de trabajo, "
    "Instituto Interdisciplinario de Economía Política de Buenos Aires (IIEP-Baires, UBA-CONICET). Versión del 6 de "
    "junio de 2026."
)
DOCUMENTO: str = "https://drive.google.com/file/d/1vAyQdLk_ZBbBYNfLChCzK1EBDt7e-kGt/view"
# Campo «Fuente» del índice: la cita, la tabla de donde salen los brotes y el enlace al documento.
FUENTE: str = f"{CITA} Tabla A.2. {DOCUMENTO}"
CRITERIO: str = (
    "Un brote es el mes en que un país que venía con al menos 18 meses seguidos de inflación interanual menor al 20 % "
    "llega al 20 %. Es crónico si duró más de dos años; no crónico si duró menos de dos años (el último mes que puede "
    "estar por encima del 20 % es el 23 después del inicio) y después la inflación quedó al menos 18 meses seguidos "
    "por debajo del 20 %; sin clasificar si es demasiado reciente o faltan datos después del brote."
)
# Brotes abiertos a fines de 2025 (Tabla A.2 del documento, «Ongoing»): ISO3 y año de inicio.
EN_CURSO: frozenset[tuple[str, int]] = frozenset({
    ("AGO", 2020), ("ARG", 2007), ("BDI", 2022), ("EGY", 2022), ("ETH", 2019), ("GHA", 2022), ("HTI", 2019),
    ("IRN", 2018), ("LAO", 2022), ("LBN", 2020), ("MWI", 2022), ("NGA", 2022), ("SLE", 2022), ("SDN", 2016),
    ("TUR", 2021), ("VEN", 2007), ("ZWE", 2018), ("PAK", 2022),
})
CLASES_BROTE: dict[int | None, str] = {1: "Crónico", 0: "No crónico", None: "Sin clasificar"}
LATAM: str = "América Latina y el Caribe"

# Conteos de la planilla: ``armar`` frena si no dan.
CONTEOS: dict[str, int] = {"brotes": 286, "paises_brotes": 105, "cronicos": 101, "no_cronicos": 181, "sin_clasificar": 4,
                           "en_curso": 18, "cronicos_en_curso": 17}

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
    """La planilla (fecha, pais, cronica) con país en castellano, ISO3 y región."""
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
    for brote in brotes:
        brote["en_curso"] = (brote["iso3"], int(brote["fecha"][:4])) in EN_CURSO
    return sorted(brotes, key=lambda b: (b["fecha"], b["pais"]))


def contar(datos: dict) -> dict[str, int]:
    brotes = datos["brotes"]
    clases = Counter(b["cronica"] for b in brotes)
    return {"brotes": len(brotes), "paises_brotes": len({b["iso3"] for b in brotes}),
            "cronicos": clases[1], "no_cronicos": clases[0], "sin_clasificar": clases[None],
            "en_curso": sum(bool(b.get("en_curso")) for b in brotes),
            "cronicos_en_curso": sum(bool(b.get("en_curso")) and b["cronica"] == 1 for b in brotes)}


def validar(datos: dict, esperados: dict[str, int] | None = None) -> None:
    """Frena si los conteos no son los de la planilla (``CONTEOS``) o si hay brotes repetidos."""
    conteos = contar(datos)
    esperados = CONTEOS if esperados is None else esperados
    distintos = {clave: (conteos[clave], valor) for clave, valor in esperados.items() if conteos[clave] != valor}
    if distintos:
        raise ValueError(f"Los conteos no coinciden (obtenido, esperado): {distintos}")
    repetidos = [k for k, n in Counter((b["iso3"], b["fecha"]) for b in datos["brotes"]).items() if n > 1]
    if repetidos:
        raise ValueError(f"Brotes repetidos (país, mes): {repetidos}")
    encontrados = {(b["iso3"], int(b["fecha"][:4])) for b in datos["brotes"] if b.get("en_curso")}
    if "en_curso" in esperados and encontrados != set(EN_CURSO):
        raise ValueError(f"Brotes en curso de la Tabla A.2 que no están en el Excel: {sorted(set(EN_CURSO) - encontrados)}")


def armar(excel: Path, esperados: dict[str, int] | None = None) -> dict:
    """El JSON versionado a partir del Excel, validado."""
    datos = {
        "_como_se_arma": (
            "No se edita a mano. Se arma con «python -m scrapers.semilla_IIEP_inflacion_cronica armar» desde "
            "semillas/iiep-inflacion-cronica/Inflaciones crónicas.xlsx, que no se versiona."
        ),
        "autor": AUTOR,
        "cita": CITA,
        "documento": DOCUMENTO,
        "criterio": CRITERIO,
        "fuentes": ("Excel del autor (286 brotes en 105 países, 1961–2022); «en curso» según la Tabla A.2 del documento. "
                    "País en castellano e ISO3 propios; región: clasificación actual del Banco Mundial."),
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
    # Una fila por brote (o programa): el diff de una revisión se lee renglón por renglón.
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


NOTA_FECHA: str = (
    "La columna fecha es el mes del evento (columna Mes); su día no es una fecha real sino el orden del evento dentro "
    "del mes (columna Orden en el mes), para que dos eventos del mismo mes no se junten."
)


def _orden_en_mes(meses: list[str]) -> list[int]:
    vistos: Counter = Counter()
    orden = []
    for mes in meses:
        vistos[mes] += 1
        orden.append(vistos[mes])
    return orden


def _nota_fecha(cantidad: int) -> list[str]:
    """La nota sobre ``fecha`` en la primera fila de la hoja; vacío en las demás."""
    return [NOTA_FECHA] + [""] * (cantidad - 1) if cantidad else []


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
        "En curso a fines de 2025": ["Sí" if b.get("en_curso") else "No" for b in brotes],
        "Orden en el mes": _orden_en_mes([b["fecha"] for b in brotes]),
        "Nota": _nota_fecha(len(brotes)),
    })


def leer(ruta: Path) -> pd.DataFrame:
    """Lo que publica la semilla en su hoja anual. Frena si el crudo ya no da el JSON versionado."""
    nuevo = armar(ruta)
    versionado = leer_eventos()
    if nuevo["brotes"] != versionado["brotes"]:
        raise ValueError(f"El crudo no da los brotes de {EVENTOS.name}: correr «armar» y revisar el cambio")
    return brotes_por_anio(versionado["brotes"])


def filas_indice(datos: pd.DataFrame) -> pd.DataFrame:
    comun = f" {CRITERIO} Se cuenta en el año en que empieza. Fuente: {CITA}"
    definiciones = {
        "total": ("brotes-inflacion-alta-a", "Brotes de inflación alta que empiezan en el año, en el mundo",
                  "Todos los brotes, incluidos los 4 sin clasificar."),
        "cronicos": ("brotes-inflacion-alta-cronicos-a", "Brotes de inflación alta crónicos que empiezan en el año",
                     "Brotes cuyo episodio de inflación alta se volvió crónico."),
        "no_cronicos": ("brotes-inflacion-alta-no-cronicos-a",
                        "Brotes de inflación alta no crónicos que empiezan en el año",
                        "Brotes que duraron menos de dos años y después quedaron al menos 18 meses seguidos por "
                        "debajo del 20 %."),
    }
    filas = []
    for clave, (id_serie, nombre, descripcion) in definiciones.items():
        valores = datos[["fecha", COLUMNAS[clave]]].dropna()
        filas.append({
            "ID": id_serie, "Código fuente": CODIGO, "Nombre serie": nombre, "Variable": id_serie.removesuffix("-a"),
            "Unidad": "Cantidad de brotes", "Valoración": "No aplica", "Descripción": descripcion + comun,
            "Frecuencia": "A", "Pestaña BD": HOJA, "Columna BD": COLUMNAS[clave], "Archivo origen": ARCHIVO,
            "Hoja origen": "Sheet1", "Origen": "Instituto Interdisciplinario de Economía Política (IIEP-UBA-CONICET)",
            "Fuente": FUENTE, "Catálogo ID": "iiep-series-macro",
            "Dataset ID": "inflaciones-cronicas", "Título dataset": "Inflaciones Crónicas",
            "Tema dataset": "Precios", "Responsable dataset": f"IIEP-UBA-CONICET ({AUTOR})",
            "Fuente de valores": "Excel de brotes del autor (semilla); conteo por año de inicio",
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "CERRADA",
            "Institución": "IIEP", "Área": "Brotes de inflación alta", "Tema": "Precios",
        })
    return pd.DataFrame(filas)


def cargar(paso: str, archivo: Path | None = None, ruta_bd: Path | None = None) -> list[dict]:
    """Escribe la hoja anual, sus series y la hoja de eventos en una sola pasada, y registra el crudo."""
    from scrapers.scraper_IED import SOLO_FECHAS_DE_LA_FUENTE, guardar_datos_preservando_formato
    from tools import lote, semillas
    from tools.generar_codificacion import generar
    archivo = archivo or semillas.ruta(CODIGO, ARCHIVO)
    if not archivo.is_file():
        raise FileNotFoundError(f"No está la semilla: {archivo}")
    datos = leer(archivo)
    hojas = {HOJA: datos, HOJA_BROTES: tabla_brotes(leer_eventos())}
    for tabla in hojas.values():
        tabla.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    with lote.abrir():
        guardar_datos_preservando_formato(ruta_bd or semillas.ARCHIVO_BD, hojas, {HOJA: FRECUENCIA, HOJA_BROTES: "D"},
                                          set(hojas))
        generar(filas_indice(datos))
    columnas = [c for c in datos.columns if c != "fecha"]
    entrada = semillas.entrada_registro(CODIGO, archivo, HOJA, columnas, datos, paso, "b",
                                        "También llena la hoja IIEP Inflacion brotes.")
    semillas.registrar(entrada)
    return [entrada]


def main(argv: list[str] | None = None) -> None:
    from tools import semillas
    parser = argparse.ArgumentParser(description="Inflaciones Crónicas (semilla IIEP)")
    ordenes = parser.add_subparsers(dest="orden", required=True)
    orden = ordenes.add_parser("armar", help="arma scrapers/eventos/inflacion_cronica.json desde el Excel")
    orden.add_argument("--excel", type=Path, default=semillas.ruta(CODIGO, ARCHIVO))
    orden = ordenes.add_parser("cargar", help="carga la hoja anual y la de eventos en BD.xlsx y las registra")
    orden.add_argument("--paso", required=True, help="quién pasó el archivo")
    orden.add_argument("--archivo", type=Path, help=f"otra ruta que semillas/{CODIGO}/{ARCHIVO}")
    args = parser.parse_args(argv)
    if args.orden == "armar":
        datos = armar(args.excel)
        escribir(datos)
        print(f"Escrito {EVENTOS}: {datos['conteos']}")
    else:
        print(json.dumps(cargar(args.paso, args.archivo), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
