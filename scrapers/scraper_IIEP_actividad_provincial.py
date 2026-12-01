"""Actividad Provincial IIEP: índice mensual de actividad por jurisdicción desde 2022.

Para cada jurisdicción p y mes t:

    I_p(t) = Σ_r  w_{p,r} · SA_r(t) · va_r / e_r

- r: las 14 letras del EMAE base 2004 sin L (administración pública) ni impuestos:
  A B C D E F G H I J K M N O.
- SA_r(t): EMAE por letra del INDEC (hoja ``INDEC EMAE Tabla Letras 9e569``, que escribe
  ``scraper_INDEC_emae.py``, que corre antes) desestacionalizado con X-13ARIMA-SEATS como
  ``seasonal::seas()`` de R por defecto (``tools/x13.py``) sobre 2004-01 en adelante. La SA se
  recalcula entera en cada corrida, así que la historia del índice se revisa cada mes.
- va_r: participación de la letra en el VAB a precios básicos de 2004, a precios de 2004, sobre el
  total sin L. INDEC, «Series por sector de actividad económica: VBP y VAB», ``sh_VBP_VAB_09_26.xls``,
  Cuadro 3, columna 2004 «Total» (``VAB_2004``). Los valores de 2004 son definitivos (año base).
  Las 14 letras más P (servicio doméstico, 0,0077853…) suman 1; P no se usa.
- w_{p,r}: participación de la letra en el empleo asalariado registrado privado de la jurisdicción
  en 2022 (OEDE/SIPA, «Boletín trimestral de empleo por provincias», edición al 4.º trimestre de
  2024, ``provinciales_serie_empleo_trimestral_2dig_2.xlsx``, sha256 d1918371…317e): promedio de
  los 4 trimestres de 2022 de la fila de la letra sobre el de la fila TOTAL; «s.d.» = 0.
  e_r es lo mismo para el total nacional: Σ_p niveles / Σ_p TOTAL. Ediciones posteriores del OEDE
  revisan 2022: la matriz queda FIJA (``EMPLEO_2022``) para reproducir el Excel original.
- «Nacional (agregado)» usa w = e, o sea Σ_r va_r · SA_r(t): el EMAE reagregado sin L.

Método, fuentes y validación contra el Excel original en ``docs/metodo_actividad_provincial_IIEP.md``.
"""

from __future__ import annotations

import re
import unicodedata
from pathlib import Path

import pandas as pd

from scrapers.scraper_IED import SOLO_FECHAS_DE_LA_FUENTE, guardar_datos_preservando_formato
from tools import lote
from tools.generar_codificacion import generar

ROOT = Path(__file__).resolve().parents[1]
ARCHIVO_BD = ROOT / "BD.xlsx"
HOJA = "IIEP Actividad Provincial M"
CODIGO = "iiep-actividad-provincial"
# sheet_name("INDEC EMAE", "emae_actividad.xls", "Tabla Letras") de scrapers/indec_workbooks.py.
HOJA_EMAE = "INDEC EMAE Tabla Letras 9e569"
URL_EMAE = "https://www.indec.gob.ar/ftp/cuadros/economia/sh_emae_actividad_base2004.xls"
INICIO = pd.Timestamp("2022-01-01")
INICIO_SA = pd.Timestamp("2004-01-01")
UNIDAD = "Índice ponderado (EMAE desestacionalizado; nivel no comparable entre jurisdicciones)"
LETRAS = tuple("ABCDEFGHIJKMNO")
NACIONAL = "Nacional (agregado)"
# Cifras significativas con que entra a X-13 cada valor del EMAE por letra. automdl (modelo ARIMA y
# outliers) está en el filo en algunas letras (hoy, A): cambia de camino con los últimos dígitos del
# insumo. Leído de BD.xlsx (v1) o de SQLite (v2) el mismo EMAE difiere en ~1e-14 y, sin redondear,
# las dos versiones publicaban números distintos (hasta 8,8e-5). Redondeado a 10 cifras, v1 y v2 le
# dan a X-13 exactamente el mismo insumo; la pérdida es ≤ 5e-10 relativa. Con el EMAE del 20/11/2026
# las 14 letras reproducen la SA del Excel original a ≤ 3e-9 relativo (el índice, a ≤ 1,1e-9). No
# estabiliza para siempre: con cada EMAE nuevo el modelo de alguna letra puede cambiar (revisión
# normal de una SA); conviene mirar los .mdl. Igual en v1 y v2: no cambiar uno solo.
CIFRAS_INSUMO_X13 = 10

# VAB a precios básicos de 2004, millones de pesos de 2004 (INDEC sh_VBP_VAB_09_26.xls, Cuadro 3,
# fila de cada letra, columna 2004 «Total»). TOTAL es el VAB total (fila 6).
VAB_2004 = {
    "A": 39125.19761309238, "B": 1442.4956022706544, "C": 24321.805819294554, "D": 91866.33049007066,
    "E": 8702.40557679583, "F": 14904.725389499732, "G": 60034.59544252889, "H": 6936.034247546362,
    "I": 29789.900144942858, "J": 15079.408740428742, "K": 53084.365734705134, "L": 21585.054481894374,
    "M": 17057.398949338643, "N": 13201.353477109182, "O": 12253.539113760007, "P": 3042.848560114448,
    "TOTAL": 412427.4593833926,
}

# Asalariados registrados privados, promedio de 2022 (OEDE _2dig_2): letras A..O sin L y TOTAL de cada
# hoja. Los nombres de hoja del OEDE: «Capital Federal», «Partidos de GBA», «Cordoba», «Rio Negro»…
EMPLEO_2022 = {
    #                        A         B        C         D          E         F          G          H          I          J         K          M          N          O          TOTAL
    "CABA": (9945.25, 470.25, 9292.0, 174501.0, 15605.0, 87573.75, 224877.5, 87951.0, 146669.75, 69080.75, 421464.5, 99356.75, 126891.5, 114610.5, 1588289.5),
    "Partidos del GBA": (9660.25, 61.5, 1738.25, 336147.5, 5502.5, 67025.75, 217153.0, 46367.5, 123143.25, 13226.75, 136780.0, 132872.75, 54483.75, 65986.0, 1210148.75),
    "Resto de Buenos Aires": (71991.25, 3735.75, 6084.75, 187844.75, 15021.75, 57550.25, 178257.25, 37669.25, 73062.0, 11224.0, 95559.75, 63347.5, 46131.25, 51303.0, 898782.5),
    "Catamarca": (2209.25, 0.0, 877.5, 5864.0, 535.75, 5492.0, 7042.25, 1346.5, 1890.25, 411.5, 2769.5, 3737.75, 2147.5, 933.5, 35257.25),
    "Chaco": (7217.75, 0.0, 49.25, 7518.5, 350.5, 7708.0, 21672.5, 1272.75, 4420.75, 1451.75, 12059.75, 7435.25, 3782.5, 5789.0, 80728.25),
    "Chubut": (3702.0, 3759.0, 13668.5, 13342.75, 2918.75, 8944.75, 21086.75, 3716.0, 8873.0, 1770.5, 6942.5, 3630.5, 4529.25, 5298.75, 102183.0),
    "Córdoba": (33086.5, 4.75, 1853.25, 112204.75, 7905.5, 35437.5, 109567.75, 20325.0, 35054.75, 7937.75, 80054.75, 45183.75, 28805.0, 26757.0, 544178.0),
    "Corrientes": (12623.0, 9.5, 175.0, 13634.5, 793.75, 5815.75, 20086.25, 3451.75, 5456.5, 1600.75, 6348.5, 4182.0, 2919.0, 4401.0, 81497.25),
    "Entre Ríos": (17911.0, 146.75, 408.5, 31035.5, 1700.75, 8632.0, 29509.25, 4066.5, 8444.25, 2545.75, 7600.25, 17410.75, 7187.25, 7565.75, 144164.25),
    "Formosa": (1728.0, 0.0, 0.0, 1822.25, 561.0, 6347.25, 7035.75, 565.25, 1707.0, 848.75, 1844.75, 1923.5, 1268.25, 1626.25, 27278.0),
    "Jujuy": (7763.0, 0.0, 2593.0, 11814.25, 564.75, 7732.25, 10235.25, 1976.0, 5168.0, 843.25, 6198.5, 3935.0, 2709.75, 3863.5, 65396.5),
    "La Pampa": (4744.5, 0.0, 627.0, 5268.25, 1849.0, 3138.25, 11309.0, 1139.5, 2313.0, 364.0, 3690.0, 2083.75, 1912.25, 2114.75, 40553.25),
    "La Rioja": (4953.75, 0.0, 140.5, 8383.75, 581.0, 3229.0, 6045.5, 1095.5, 1128.75, 637.75, 1745.0, 1583.75, 1685.75, 1226.5, 32436.5),
    "Mendoza": (26225.5, 0.0, 4171.25, 46896.5, 3243.0, 17003.5, 51023.5, 13658.5, 22697.75, 4263.25, 34964.25, 18961.25, 11937.75, 12403.5, 267449.5),
    "Misiones": (11128.75, 0.0, 208.5, 22651.25, 1843.0, 9595.75, 21928.75, 4651.0, 9035.0, 1398.5, 7617.0, 10770.5, 3953.5, 7218.75, 112000.25),
    "Neuquén": (3638.25, 137.0, 22381.75, 9355.25, 1951.25, 17692.75, 22205.75, 8072.0, 10461.5, 1298.0, 15456.75, 4417.5, 6357.0, 6526.25, 129951.0),
    "Río Negro": (19919.0, 276.5, 3417.5, 13677.25, 1912.25, 7241.25, 25532.5, 8882.0, 8680.0, 1653.0, 8385.0, 5399.25, 5731.0, 7165.0, 117871.5),
    "Salta": (19886.25, 0.0, 3169.25, 16585.5, 1016.5, 13260.5, 21721.75, 5442.5, 8610.25, 2087.5, 11365.0, 9975.0, 5277.5, 6085.0, 124482.5),
    "San Juan": (5891.25, 0.0, 3358.0, 13934.25, 400.75, 14687.0, 14443.25, 3104.0, 5974.25, 1215.25, 9297.5, 7605.5, 5000.0, 5097.0, 90008.0),
    "San Luis": (3218.25, 0.0, 218.5, 16786.5, 610.0, 3746.5, 10493.75, 1961.0, 2718.75, 875.75, 6337.25, 4888.5, 2129.25, 3209.0, 57193.0),
    "Santa Cruz": (1470.75, 3766.0, 14029.5, 3168.0, 472.25, 6995.5, 8789.25, 4443.25, 6193.0, 663.25, 5413.75, 2200.25, 2204.75, 2836.75, 62646.25),
    "Santa Fe": (27066.25, 0.0, 971.25, 135720.0, 4982.75, 37241.25, 105480.0, 15167.5, 42127.25, 13957.75, 55728.75, 44103.0, 26823.0, 35600.75, 544969.5),
    "Santiago del Estero": (4702.75, 0.0, 273.25, 5626.75, 903.5, 9171.25, 14472.25, 2383.75, 3224.75, 1014.75, 3301.0, 6437.0, 2400.25, 3555.75, 57467.0),
    "Tierra del Fuego": (517.0, 542.75, 883.0, 12396.5, 214.5, 2245.5, 6231.5, 3296.25, 3799.25, 421.0, 2709.0, 2348.5, 1229.0, 1783.0, 38616.75),
    "Tucumán": (38835.0, 0.0, 219.25, 26383.25, 1054.0, 9953.75, 30919.75, 4914.0, 14509.75, 3103.25, 24445.75, 13989.5, 8645.25, 6638.75, 183611.25),
}
JURISDICCIONES = tuple(EMPLEO_2022)
COLUMNAS = (*JURISDICCIONES, NACIONAL)


# Dos series del Excel de Waldman, hoja «2. Actividad provincial», que se derivan de las 26:
# - BG: Buenos Aires completa como el promedio simple de Partidos del GBA y Resto de Buenos Aires, cada uno en
#   base junio 2022 = 100 (columnas AF y AG);
# - CE: cuántas de las 24 jurisdicciones (CABA, Buenos Aires completa y las 22 provincias restantes) están por
#   encima de junio 2022 (BF:CC, «1 si la base junio 2022 pasa de 100»), desde julio de 2022.
BASE_RELATIVA = pd.Timestamp("2022-06-01")
DESDE_CUENTA = pd.Timestamp("2022-07-01")
TOTAL_BA = "Provincia de Buenos Aires (total)"
POR_ENCIMA = "Jurisdicciones por encima de junio 2022"
PARTES_BA = ("Partidos del GBA", "Resto de Buenos Aires")
AGREGADOS = (TOTAL_BA, POR_ENCIMA)
UNIDAD_TOTAL_BA = "Índice base junio 2022 = 100"
UNIDAD_POR_ENCIMA = "Cantidad de jurisdicciones (de 0 a 24)"


def sumar_agregados(serie: pd.DataFrame) -> pd.DataFrame:
    """Agrega a ``serie`` (``fecha`` y las 26 columnas) el total de Buenos Aires y la cuenta de jurisdicciones."""
    datos = serie.set_index("fecha")
    if BASE_RELATIVA not in datos.index:
        raise ValueError(f"La serie no trae {BASE_RELATIVA:%Y-%m}, la base de los agregados")
    jurisdicciones = [c for c in JURISDICCIONES]
    base = datos[jurisdicciones] / datos.loc[BASE_RELATIVA, jurisdicciones] * 100
    total = (base[PARTES_BA[0]] + base[PARTES_BA[1]]) / 2
    veinticuatro = base.drop(columns=list(PARTES_BA)).assign(**{TOTAL_BA: total})
    cuenta = (veinticuatro > 100).sum(axis=1).astype(float).where(datos.index >= DESDE_CUENTA)
    return datos.assign(**{TOTAL_BA: total, POR_ENCIMA: cuenta}).reset_index()


def ponderacion_va() -> pd.Series:
    """va_r = VAB_r(2004) / (VAB total 2004 − VAB_L(2004))."""
    denominador = VAB_2004["TOTAL"] - VAB_2004["L"]
    return pd.Series({letra: VAB_2004[letra] / denominador for letra in LETRAS})


def pesos_empleo() -> pd.DataFrame:
    """w_{p,r}: letras en filas, las 26 columnas en columnas (la última, e_r nacional)."""
    niveles = pd.DataFrame({p: valores[:-1] for p, valores in EMPLEO_2022.items()}, index=list(LETRAS))
    totales = pd.Series({p: valores[-1] for p, valores in EMPLEO_2022.items()})
    pesos = niveles / totales
    pesos[NACIONAL] = niveles.sum(axis=1) / totales.sum()
    return pesos


def calcular_indice(sa: pd.DataFrame, desde: pd.Timestamp = INICIO) -> pd.DataFrame:
    """Índice por jurisdicción desde ``desde`` a partir del EMAE desestacionalizado por letra.

    ``sa``: índice de fechas (inicio de mes), una columna por letra de ``LETRAS``.
    """
    faltan = [letra for letra in LETRAS if letra not in sa.columns]
    if faltan:
        raise ValueError(f"falta el EMAE desestacionalizado de las letras {faltan}")
    pesos = pesos_empleo()
    factor = ponderacion_va() / pesos[NACIONAL]
    tramo = sa.loc[sa.index >= desde, list(LETRAS)].astype(float)
    if tramo.isna().any().any():
        raise ValueError("el EMAE desestacionalizado tiene huecos desde " + f"{desde:%Y-%m}")
    indice = tramo @ pesos.mul(factor, axis=0)
    indice = indice[list(COLUMNAS)]
    indice.index.name = "fecha"
    return sumar_agregados(indice.reset_index())


def _letra(columna: str) -> str | None:
    m = re.match(r"\s*([A-P])\s+-\s", str(columna))
    return m.group(1) if m else None


# Modelo de X-13 de cada letra en la corrida anterior: un cambio (automdl puede elegir otro con un EMAE nuevo)
# revisa la historia de las provincias que más pesan en esa rama, y queda como AVISO en «Estado corrida».
ARCHIVO_MODELOS = Path(__file__).resolve().parents[1] / "fuentes_BD" / "IIEP" / "ActividadProvincial" / "modelos_x13.json"


def avisar_cambios_de_modelo(modelos: dict, archivo: Path | None = None) -> list[str]:
    """Compara los modelos de esta corrida con los de la anterior, avisa los cambios y guarda los nuevos."""
    import json
    archivo = archivo or ARCHIVO_MODELOS
    anteriores = json.loads(archivo.read_text(encoding="utf-8")) if archivo.is_file() else {}
    cambios = [f"{letra}: {anteriores[letra]} → {modelo}" for letra, modelo in sorted(modelos.items())
               if letra in anteriores and anteriores[letra] != modelo]
    for cambio in cambios:
        print(f"AVISO actividad provincial: X-13 cambió el modelo de la letra {cambio}", flush=True)
    archivo.parent.mkdir(parents=True, exist_ok=True)
    archivo.write_text(json.dumps(dict(sorted(modelos.items())), ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    return cambios


def leer_emae(hoja: pd.DataFrame) -> pd.DataFrame:
    """EMAE original por letra desde la hoja de la base, con índice mensual sin huecos."""
    por_letra = {_letra(c): c for c in hoja.columns if _letra(c)}
    faltan = [letra for letra in LETRAS if letra not in por_letra]
    if faltan:
        raise ValueError(f"la hoja {HOJA_EMAE} no trae las letras {faltan}")
    datos = hoja[[por_letra[letra] for letra in LETRAS]].apply(pd.to_numeric, errors="coerce")
    datos.columns = list(LETRAS)
    datos.index = pd.to_datetime(hoja["fecha"]).dt.to_period("M").dt.to_timestamp()
    datos = datos.sort_index().dropna(how="all")
    if datos.index.duplicated().any():
        raise ValueError(f"la hoja {HOJA_EMAE} tiene meses repetidos")
    # Como en la v2: X-13 corre desde 2004-01 y sin huecos; una hoja recortada daría otra desestacionalización.
    esperado = pd.date_range(INICIO_SA, datos.index.max(), freq="MS")
    if len(datos) == 0 or datos.index.min() != INICIO_SA or not datos.index.equals(esperado) or datos.isna().any().any():
        raise ValueError(f"El EMAE por letra de {HOJA_EMAE} tiene huecos o no empieza en {INICIO_SA:%Y-%m}")
    return datos


def insumo_x13(original: pd.DataFrame) -> pd.DataFrame:
    """EMAE por letra redondeado a ``CIFRAS_INSUMO_X13`` cifras significativas (lo que recibe X-13)."""
    return original.apply(lambda columna: columna.map(lambda valor: float(f"{valor:.{CIFRAS_INSUMO_X13}g}")))


def desestacionalizar(original: pd.DataFrame, modelos: dict | None = None) -> pd.DataFrame:
    """X-13 por letra sobre el insumo redondeado (hasta 4 a la vez). Falla claro si no hay binario."""
    from tools import x13
    return x13.desestacionalizar_columnas(insumo_x13(original), modelos=modelos)


def _slug(texto: str) -> str:
    plano = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode().casefold()
    return re.sub(r"[^a-z0-9]+", "-", plano).strip("-")


def descripcion(columna: str) -> str:
    if columna == NACIONAL:
        quien = ("Agregado nacional del mismo cálculo con los pesos de empleo nacionales: se aproxima al EMAE por "
                 "letra desestacionalizado reagregado con su valor agregado de 2004, sin administración pública ni "
                 "impuestos netos de subsidios (sus pesos suman 0,992).")
    else:
        quien = (f"Actividad de {columna}: EMAE por letra desestacionalizado ponderado por el valor agregado de 2004 "
                 f"y por el peso de cada rama en el empleo de {columna} relativo a su peso en el empleo nacional.")
    return (f"{quien} I(t) = Σ_r w_r · SA_r(t) · va_r / e_r sobre 14 ramas (sin administración pública). "
            "Fuentes: EMAE por letra del INDEC (base 2004) desestacionalizado con X-13ARIMA-SEATS; empleo asalariado "
            "registrado privado 2022 (OEDE/SIPA); VAB 2004 del INDEC. La desestacionalización se recalcula entera "
            "cada mes, así que toda la serie se revisa.")


def descripcion_agregado(columna: str) -> str:
    if columna == TOTAL_BA:
        return ("Provincia de Buenos Aires completa, como la arma el Excel de Waldman: promedio simple de Partidos del "
                "GBA y Resto de Buenos Aires, cada uno en base junio 2022 = 100. No pondera por el tamaño de cada parte.")
    return ("Cuántas de las 24 jurisdicciones (CABA, la provincia de Buenos Aires completa y las otras 22 provincias) "
            "tienen la actividad por encima de junio 2022 (su índice base junio 2022 = 100 pasa de 100). Desde julio "
            "de 2022.")


def filas_indice(serie: pd.DataFrame) -> pd.DataFrame:
    filas = []
    for columna in (*COLUMNAS, *AGREGADOS):
        valores = serie[["fecha", columna]].dropna()
        slug = "nacional" if columna == NACIONAL else _slug(columna)
        filas.append({
            "ID": f"actividad-provincial-{slug}-m", "Código fuente": CODIGO,
            "Nombre serie": f"Actividad Provincial · {columna}", "Variable": f"actividad_provincial_{slug.replace('-', '_')}",
            "Unidad": {TOTAL_BA: UNIDAD_TOTAL_BA, POR_ENCIMA: UNIDAD_POR_ENCIMA}.get(columna, UNIDAD),
            "Valoración": "No aplica",
            "Descripción": descripcion_agregado(columna) if columna in AGREGADOS else descripcion(columna),
            "Frecuencia": "M", "Pestaña BD": HOJA, "Columna BD": columna,
            "Archivo origen": "sh_emae_actividad_base2004.xls", "Hoja origen": "Tabla Letras",
            "Origen": "Instituto Interdisciplinario de Economía Política (IIEP-UBA-CONICET)",
            "Fuente": URL_EMAE, "Catálogo ID": "iiep-series-macro", "Dataset ID": "actividad-provincial",
            "Título dataset": "Actividad Provincial", "Tema dataset": "Actividad económica por jurisdicción",
            "Responsable dataset": "IIEP-UBA-CONICET (Joaquín Waldman)",
            "Fuente de valores": "Cálculo propio: EMAE por letra (INDEC) desestacionalizado con X-13ARIMA-SEATS, "
                                 "ponderado por empleo provincial 2022 (OEDE/SIPA) y VAB 2004 (INDEC)",
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "VIGENTE",
            "Institución": "IIEP", "Área": "Actividad Provincial", "Tema": "Actividad",
        })
    return pd.DataFrame(filas)


def procesar() -> dict[str, object]:
    # Vía el lote: en una corrida completa ve el EMAE recién actualizado aunque no esté escrito.
    original = leer_emae(lote.leer_hoja(ARCHIVO_BD, HOJA_EMAE))
    # Todo se calcula antes de escribir: si X-13 no está o falla, la hoja queda como estaba.
    modelos: dict = {}
    serie = calcular_indice(desestacionalizar(original, modelos=modelos))
    avisar_cambios_de_modelo(modelos)
    serie.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    guardar_datos_preservando_formato(ARCHIVO_BD, {HOJA: serie}, {HOJA: "M"}, {HOJA})
    generar(filas_indice(serie))
    resumen = {"series": len(COLUMNAS), "meses": len(serie), "desde": serie["fecha"].min(), "hasta": serie["fecha"].max()}
    print(f"IIEP actividad provincial terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar()


if __name__ == "__main__":
    ejecutar()
