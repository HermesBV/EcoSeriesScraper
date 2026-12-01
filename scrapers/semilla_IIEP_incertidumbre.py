"""Índice de incertidumbre multidimensional (IIEP): semilla, caso b de ``docs/semillas.md``.

Mira, Montes Rojas y Fernández, «Dollars Left Untouched» (LXI Reunión Anual de la AAEP,
2026), anexo «Multidimensional Uncertainty Index»: el primer componente principal de quince
variables mensuales estandarizadas (inflación y su incertidumbre, brecha y volatilidades
cambiarias, volatilidad de tasas, del MERVAL y del riesgo país, VIX, confianza, EPU y búsquedas
en Google), reescalado a media 0 y desvío 1.

El archivo es ``Variables Incertidumbre.xlsx`` de los autores (hoja «Variables Procesadas»), en
``semillas/iiep-incertidumbre/``. No se versiona; sí ``semilla_IIEP_incertidumbre.json``, con los
parámetros congelados de la estimación en la muestra del documento (2004-01 a 2026-04: medias y
desvíos de cada variable, coeficientes del primer componente, media y desvío de ese componente)
y las variables de esa muestra. En el Excel, las filas de 2026 de la hoja «Mensual» quedaron corridas
10 columnas: los doce términos de Google Trends de enero a abril de 2026 se vuelven a su columna
(``terminos_corridos``) y el EPU de esos meses, cuyos datos crudos faltan, se reconstruye desde su
fuente (``RECONSTRUIDOS``). La historia publicada sale de esa muestra y cada mes nuevo se calcula
con esos mismos pesos.

Actualizar: lo normal es la corrida diaria (``scraper_IIEP_incertidumbre.py``, con las variables
rehechas desde sus fuentes). Como respaldo, el Excel actualizado de los autores se pone en
``semillas/iiep-incertidumbre/`` y se carga con ``python -m tools.semillas cargar
semilla_IIEP_incertidumbre --paso Hermes``. Cada variable del Excel es un z sobre toda su historia,
así que al agregar meses cambia su escala: se la vuelve a llevar a la de la muestra con una recta
ajustada en los meses en común. Es exacta para una variable simple; para las compuestas (EPU y
Google Trends, promedios de varios z) es una aproximación muy buena, que empeora a medida que la
historia crece (R² 0,9999 con un año más, 0,9998 con tres). Si no ajusta, la carga se detiene. Cada
versión entra en los meses que tienen todas sus variables, nunca antes del comienzo de su muestra.

Versiones publicadas: la principal (15 variables), la reducida (10 variables: sin VIX, EMBI,
volatilidad del EMBI, EPU ni MERVAL; correlación 0,981 con la principal), la de Google Trends
(primer componente de los doce términos de búsqueda, hoja «PCA GT» del Excel; no está en el
documento, la publica el autor) y la contribución de cada variable a la principal (coeficiente ×
variable estandarizada ÷ desvío del componente; suman el índice). Los controles de robustez del
Excel (sin IPC, winsorizado) no se publican.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from scrapers.scraper_IIEP_restriccion_cambiaria import AUTORES, DOCUMENTO

CODIGO = "iiep-incertidumbre"
HOJA = "IIEP Incertidumbre M"
FRECUENCIA = "M"
ARCHIVO = "Variables Incertidumbre.xlsx"
HOJA_ORIGEN = "Variables Procesadas"
PARAMETROS = Path(__file__).with_suffix(".json")
# Una recta peor que esto entre el Excel nuevo y la muestra congelada no es un cambio de escala (las
# variables compuestas pierden algo de linealidad con cada año que se agrega a su historia).
R2_MINIMO = 0.999
# En el Excel de los autores, las filas de 2026 de la hoja «Mensual» quedaron corridas 10 columnas a la
# izquierda. Los doce z de Google Trends de esos meses están en AH:AS (posiciones 33 a 44 de la fila) y se
# vuelven a su columna: su promedio es exactamente el «GT (Z)» de «Variables Procesadas». Los datos crudos del
# EPU de esos meses no están, así que el EPU se reconstruye desde su fuente (``iiep_incertidumbre_fuentes``),
# llevado a la escala del Excel con la recta ajustada en el resto de la muestra.
MESES_2026 = ("2026-01-01", "2026-02-01", "2026-03-01", "2026-04-01")
POSICION_Z_GT_CORRIDOS = 33
RECONSTRUIDOS = {"EPU (Z)": MESES_2026}
# Un mes nuevo con una variable estandarizada más extrema que esto es casi seguro un error de carga.
Z_MAXIMO = 10.0

# Columna del Excel -> (nombre en castellano, identificador)
VARIABLES = {
    "IPC (Z)": ("Inflación mensual", "inflacion"),
    "Incertidumbre IPC": ("Incertidumbre inflacionaria", "incertidumbre-inflacion"),
    "ICC (Z)": ("Confianza del consumidor (UTDT, signo invertido)", "confianza-consumidor"),
    "ICG (Z)": ("Confianza en el gobierno (UTDT, signo invertido)", "confianza-gobierno"),
    "Volatilidad A3500": ("Volatilidad del tipo de cambio A3500", "volatilidad-a3500"),
    "Volatilidad Blue": ("Volatilidad del dólar blue", "volatilidad-blue"),
    "Brecha (Z)": ("Brecha cambiaria", "brecha"),
    "BAIBAR (Z)": ("Volatilidad de la BAIBAR", "volatilidad-baibar"),
    "BADLAR (Z)": ("Volatilidad de la BADLAR", "volatilidad-badlar"),
    "IMV (GK - Z)": ("Volatilidad del MERVAL (Garman-Klass)", "volatilidad-merval"),
    "EMBI (Z)": ("Riesgo país (EMBI)", "embi"),
    "EMBI Var (Z)": ("Volatilidad del riesgo país", "volatilidad-embi"),
    "VIXCLS (Z)": ("VIX", "vix"),
    "EPU (Z)": ("Incertidumbre de política económica (EPU)", "epu"),
    "GT (Z)": ("Búsquedas en Google (Google Trends)", "google-trends"),
}
# Términos de Google Trends de la versión GT (hoja «Mensual», ya estandarizados) -> (nombre, identificador).
VARIABLES_GT = {
    "(Z) GT 'incertidumbre'": ("«incertidumbre»", "incertidumbre"),
    "(Z) GT 'que va a pasar'": ("«qué va a pasar»", "que-va-a-pasar"),
    "(Z) GT 'ansiedad'": ("«ansiedad»", "ansiedad"),
    "(Z) GT 'estres'": ("«estrés»", "estres"),
    "(Z) GT 'panico'": ("«pánico»", "panico"),
    "(Z) GT 'nervios'": ("«nervios»", "nervios"),
    "(Z) GT 'ataque de panico'": ("«ataque de pánico»", "ataque-de-panico"),
    "(Z) GT 'conseguir trabajo'": ("«conseguir trabajo»", "conseguir-trabajo"),
    "(Z) GT 'que estudiar'": ("«qué estudiar»", "que-estudiar"),
    "(Z) GT 'comprar dolares'": ("«comprar dólares»", "comprar-dolares"),
    "(Z) GT 'corralito'": ("«corralito»", "corralito"),
    "(Z) GT 'devaluacion'": ("«devaluación»", "devaluacion"),
}
HOJA_GT = "Mensual"
VERSIONES = {
    "principal": list(VARIABLES),
    "reducida": ["IPC (Z)", "Incertidumbre IPC", "ICC (Z)", "ICG (Z)", "Volatilidad A3500", "Volatilidad Blue",
                 "Brecha (Z)", "BAIBAR (Z)", "BADLAR (Z)", "GT (Z)"],
    "gt": list(VARIABLES_GT),
}
COLUMNA_INDICE = {"principal": "Índice de incertidumbre (z)", "reducida": "Índice de incertidumbre, versión reducida (z)",
                  "gt": "Índice de incertidumbre, versión Google Trends (z)"}
TODAS = [*VARIABLES, *VARIABLES_GT]


def columna_contribucion(variable: str) -> str:
    return f"Contribución: {VARIABLES[variable][0]}"


def _normalizar(nombre: object) -> str:
    return " ".join(str(nombre).split())


def _leer_hoja(ruta: Path, hoja: str, columnas: list[str], obligatorias: bool) -> pd.DataFrame:
    try:
        datos = pd.read_excel(ruta, sheet_name=hoja)
    except ValueError:
        if obligatorias:
            raise
        return pd.DataFrame(columns=["fecha"])
    datos.columns = [_normalizar(c) for c in datos.columns]
    faltan = [v for v in columnas if v not in datos.columns]
    if faltan and obligatorias:
        raise ValueError(f"La hoja {hoja} no trae {faltan}")
    datos["fecha"] = pd.to_datetime(datos["Fecha"], errors="coerce")
    datos = datos.dropna(subset=["fecha"])
    datos["fecha"] = datos["fecha"].dt.to_period("M").dt.to_timestamp()
    presentes = [v for v in columnas if v in datos.columns]
    salida = datos[["fecha", *presentes]].copy()
    for variable in presentes:
        salida[variable] = pd.to_numeric(salida[variable], errors="coerce")
    salida = salida.drop_duplicates()
    repetidos = salida.loc[salida["fecha"].duplicated(), "fecha"]
    if len(repetidos):
        raise ValueError(f"La hoja {hoja} tiene meses repetidos con valores distintos: "
                         + ", ".join(f"{f:%Y-%m}" for f in repetidos.unique()))
    return salida


def leer_variables(ruta: Path) -> pd.DataFrame:
    """Las quince variables procesadas y los doce términos de Google Trends del Excel de los autores, por mes."""
    variables = _leer_hoja(ruta, HOJA_ORIGEN, list(VARIABLES), obligatorias=True)
    terminos = _leer_hoja(ruta, HOJA_GT, list(VARIABLES_GT), obligatorias=False)
    salida = variables.merge(terminos, on="fecha", how="outer") if len(terminos.columns) > 1 else variables
    return salida.sort_values("fecha").reset_index(drop=True)


def congelar_version(variables: pd.DataFrame, columnas: list[str]) -> dict:
    """PCA de la muestra (desvíos poblacionales, como el Excel), orientado a que más sea más incertidumbre."""
    muestra = variables[columnas].to_numpy(dtype=float)
    media, desvio = muestra.mean(axis=0), muestra.std(axis=0)
    estandar = (muestra - media) / desvio
    valores, vectores = np.linalg.eigh(np.corrcoef(estandar, rowvar=False))
    orden = np.argsort(valores)[::-1]
    coeficientes = vectores[:, orden[0]]
    coeficientes = coeficientes * np.sign(coeficientes.sum())
    componente = estandar @ coeficientes
    return {
        "variables": columnas, "media": media.tolist(), "desvio": desvio.tolist(),
        "coeficientes": coeficientes.tolist(), "media_pc1": float(componente.mean()),
        "desvio_pc1": float(componente.std()), "varianza_pc1_pct": float(100 * valores[orden[0]] / valores.sum()),
    }


def cargar_parametros(ruta: Path = PARAMETROS) -> dict:
    return json.loads(ruta.read_text(encoding="utf-8"))


def referencia(parametros: dict) -> pd.DataFrame:
    datos = pd.DataFrame(parametros["referencia"])
    datos["fecha"] = pd.to_datetime(datos["fecha"])
    return datos.astype({v: float for v in datos.columns if v != "fecha"})


def _columna_nueva(variables: pd.DataFrame, variable: str) -> str | None:
    """La columna de ``variable`` en los datos nuevos: el mismo nombre, o sin «(Z) » (los términos de Google
    Trends rehechos desde la fuente llegan sin estandarizar, como en las columnas crudas de «Mensual»)."""
    for nombre in (variable, variable.removeprefix("(Z) ")):
        if nombre in variables.columns:
            return nombre
    return None


def reanclar(variables: pd.DataFrame, parametros: dict, r2_minimo: float = R2_MINIMO,
             sin_datos: str = "error") -> pd.DataFrame:
    """Lleva cada variable del Excel a la escala de la muestra congelada; en la muestra, usa la congelada."""
    ref = referencia(parametros).set_index("fecha")
    nuevo = variables.set_index("fecha")
    salida = pd.DataFrame(index=nuevo.index.union(ref.index))
    for variable in [v for v in TODAS if v in ref.columns]:
        columna = _columna_nueva(variables, variable)
        if columna is not None:
            comun = pd.concat([nuevo[columna].rename("x"), ref[variable].rename("y")], axis=1).dropna()
        if columna is None or len(comun) < 24:
            # Sin datos nuevos de la variable: queda la muestra del documento y los meses nuevos no salen.
            if variable in VARIABLES and sin_datos == "error":
                raise ValueError(f"Faltan los datos de {variable}")
            if variable in VARIABLES:
                print(f"AVISO incertidumbre: sin datos nuevos de {variable}; el índice queda en su último mes "
                      "completo", flush=True)
            salida[variable] = ref[variable].reindex(salida.index)
            continue
        pendiente, ordenada = np.polyfit(comun["x"], comun["y"], 1)
        residuo = comun["y"] - (ordenada + pendiente * comun["x"])
        r2 = 1 - residuo.var() / comun["y"].var()
        if r2 < r2_minimo or pendiente <= 0:
            raise ValueError(f"{variable}: en los meses de la muestra no es la misma serie (R² {r2:.6f}); "
                             "revisar el Excel antes de cargarlo")
        salida[variable] = ordenada + pendiente * nuevo[columna].reindex(salida.index)
        muestra = ref[variable].dropna()
        salida.loc[muestra.index, variable] = muestra
    return salida.reset_index().rename(columns={"index": "fecha"})


def calcular(variables: pd.DataFrame, parametros: dict) -> pd.DataFrame:
    """Índices y contribuciones con los parámetros congelados; sólo los meses con todas las variables."""
    resultado = variables[["fecha"]].copy()
    ref = referencia(parametros)
    for version, p in parametros["versiones"].items():
        columnas = p["variables"]
        if any(c not in variables.columns for c in columnas):
            continue
        muestra = set(ref.loc[ref[columnas].notna().all(axis=1), "fecha"])
        estandar = (variables[columnas].to_numpy(dtype=float) - p["media"]) / p["desvio"]
        completo = ~np.isnan(estandar).any(axis=1) & (variables["fecha"] >= min(muestra)).to_numpy()
        nuevos = completo & ~variables["fecha"].isin(muestra).to_numpy()
        if nuevos.any() and np.abs(estandar[nuevos]).max() > Z_MAXIMO:
            fila, columna = np.argwhere(np.abs(estandar[nuevos]) > Z_MAXIMO)[0]
            mes = variables.loc[nuevos, "fecha"].iloc[fila]
            raise ValueError(f"{columnas[columna]} en {mes:%Y-%m}: {estandar[nuevos][fila, columna]:.1f} desvíos; "
                             "parece un error de carga")
        aportes = estandar * np.array(p["coeficientes"]) / p["desvio_pc1"]
        indice = (estandar @ np.array(p["coeficientes"]) - p["media_pc1"]) / p["desvio_pc1"]
        resultado[COLUMNA_INDICE[version]] = np.where(completo, indice, np.nan)
        if version == "principal":
            for posicion, variable in enumerate(columnas):
                resultado[columna_contribucion(variable)] = np.where(completo, aportes[:, posicion], np.nan)
    indices = [c for c in COLUMNA_INDICE.values() if c in resultado.columns]
    resultado = resultado.dropna(how="all", subset=indices)
    return resultado.sort_values("fecha").reset_index(drop=True)


def leer(ruta: Path) -> pd.DataFrame:
    """Lo que publica la semilla: los tres índices y las contribuciones, con los parámetros congelados."""
    parametros = cargar_parametros()
    return calcular(reanclar(leer_variables(ruta), parametros), parametros)


def _porcentaje(valor: float) -> str:
    return f"{valor:.1f}".replace(".", ",")


def filas_indice(datos: pd.DataFrame) -> pd.DataFrame:
    parametros = cargar_parametros()
    varianza = {v: _porcentaje(p["varianza_pc1_pct"]) for v, p in parametros["versiones"].items()}
    publicado = calcular(referencia(parametros), parametros)[list(COLUMNA_INDICE.values())].dropna()
    correlacion = {v: f"{publicado[COLUMNA_INDICE['principal']].corr(publicado[COLUMNA_INDICE[v]]):.3f}".replace(".", ",")
                   for v in ("reducida", "gt")}
    comun = (" Primer componente principal de variables mensuales estandarizadas, con los pesos y la normalización "
             "estimados en la muestra 2004-01 a 2026-04 y congelados. Difiere levemente de la estimación del documento "
             "de trabajo porque los datos de EPU de enero a abril de 2026 se reconstruyeron desde su fuente. En los meses "
             "nuevos, cada variable se rehace desde su fuente, se lleva a la escala de la muestra y se combina con los "
             "mismos pesos; desde octubre de 2026 la volatilidad del MERVAL sale del MSCI MERVAL.")
    principal = VERSIONES["principal"]
    definiciones = [
        ("incertidumbre-z-m", COLUMNA_INDICE["principal"], "Índice de incertidumbre multidimensional",
         "Desvíos estándar",
         "Resume quince variables de cinco dimensiones: condiciones macroeconómicas, tensión cambiaria, volatilidad "
         "financiera, confianza e incertidumbre de política, y búsquedas en Google sobre incertidumbre y decisiones "
         "económicas. Más alto, más incertidumbre; media 0 y desvío 1 en la muestra. El primer componente explica el "
         f"{varianza['principal']} % de la varianza."),
        ("incertidumbre-reducido-z-m", COLUMNA_INDICE["reducida"], "Índice de incertidumbre multidimensional, versión reducida",
         "Desvíos estándar",
         "Versión con diez variables: sin VIX, riesgo país y su volatilidad, EPU ni volatilidad del MERVAL. Correlación "
         f"de {correlacion['reducida']} con el índice principal."),
        ("incertidumbre-gt-z-m", COLUMNA_INDICE["gt"], "Índice de incertidumbre multidimensional, versión Google Trends",
         "Desvíos estándar",
         "Primer componente principal de doce búsquedas en Google en la Argentina (" +
         ", ".join(nombre for nombre, _ in VARIABLES_GT.values()) + f"), cada una estandarizada; explica el {varianza['gt']} % "
         f"de su varianza y tiene una correlación de {correlacion['gt']} con el índice principal. No está en el documento: "
         "es una versión del Excel de trabajo de los autores."),
    ]
    definiciones += [
        (f"incertidumbre-contribucion-{VARIABLES[v][1]}-m", columna_contribucion(v),
         f"Contribución al índice de incertidumbre: {VARIABLES[v][0]}", "Desvíos estándar del índice",
         f"Aporte de «{VARIABLES[v][0]}» al índice principal: su coeficiente por la variable estandarizada, dividido "
         "por el desvío del componente. Las quince contribuciones suman el índice.")
        for v in principal
    ]
    filas = []
    comun_gt = (" Los pesos y la normalización se estimaron en la muestra 2004-01 a 2026-04 y quedan fijos para los meses nuevos, en los que cada término "
                "se vuelve a bajar de Google Trends y se lleva a la escala de la muestra.")
    for id_serie, columna, nombre, unidad, descripcion in definiciones:
        if columna not in datos.columns:
            continue
        es_gt = id_serie == "incertidumbre-gt-z-m"
        valores = datos[["fecha", columna]].dropna()
        filas.append({
            "ID": id_serie, "Código fuente": CODIGO, "Nombre serie": nombre, "Variable": id_serie.removesuffix("-m"),
            "Unidad": unidad, "Valoración": "No aplica", "Descripción": descripcion + (comun_gt if es_gt else comun),
            "Frecuencia": "M", "Pestaña BD": HOJA, "Columna BD": columna, "Archivo origen": ARCHIVO,
            "Hoja origen": HOJA_GT if es_gt else HOJA_ORIGEN,
            "Origen": "Instituto Interdisciplinario de Economía Política (IIEP-UBA-CONICET)", "Fuente": DOCUMENTO,
            "Catálogo ID": "iiep-series-macro", "Dataset ID": "incertidumbre-multidimensional",
            "Título dataset": "Índice de incertidumbre multidimensional", "Tema dataset": "Incertidumbre",
            "Responsable dataset": f"IIEP-UBA-CONICET ({AUTORES})",
            "Fuente de valores": "Variables procesadas de los autores y de sus fuentes, con parámetros congelados",
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "VIGENTE",
            "Institución": "IIEP", "Área": "Incertidumbre", "Tema": "Mercados financieros",
        })
    return pd.DataFrame(filas)


def terminos_corridos(ruta: Path) -> pd.DataFrame:
    """Los doce z de Google Trends de ``MESES_2026``, tomados de las filas corridas de «Mensual» y verificados
    contra el «GT (Z)» de «Variables Procesadas», que es su promedio."""
    crudo = pd.read_excel(ruta, sheet_name=HOJA_GT, header=None)
    fechas = pd.to_datetime(crudo.iloc[:, 0], errors="coerce").dt.to_period("M").dt.to_timestamp()
    terminos = list(VARIABLES_GT)
    filas = []
    for mes in pd.to_datetime(list(MESES_2026)):
        fila = crudo[fechas == mes]
        if len(fila) != 1:
            raise ValueError(f"La hoja {HOJA_GT} no tiene una fila para {mes:%Y-%m}")
        valores = fila.iloc[0, POSICION_Z_GT_CORRIDOS:POSICION_Z_GT_CORRIDOS + len(terminos)].astype(float).tolist()
        filas.append({"fecha": mes, **dict(zip(terminos, valores))})
    corridos = pd.DataFrame(filas)
    procesadas = _leer_hoja(ruta, HOJA_ORIGEN, ["GT (Z)"], obligatorias=True).set_index("fecha")["GT (Z)"]
    diferencia = (corridos.set_index("fecha")[terminos].mean(axis=1) - procesadas.reindex(corridos["fecha"])).abs().max()
    if not diferencia < 1e-9:
        raise ValueError(f"Los términos corridos de {HOJA_GT} no promedian el GT (Z) de {HOJA_ORIGEN} ({diferencia})")
    return corridos


def reconstruir(muestra: pd.DataFrame, fuentes: pd.DataFrame, r2_minimo: float = R2_MINIMO) -> pd.DataFrame:
    """La muestra con los datos de ``RECONSTRUIDOS`` rehechos desde la fuente, en la escala del Excel (recta
    ajustada en los demás meses de la muestra)."""
    salida = muestra.set_index("fecha").copy()
    nuevo = fuentes.set_index("fecha")
    for variable, meses in RECONSTRUIDOS.items():
        meses = pd.to_datetime(list(meses))
        columna = _columna_nueva(fuentes, variable)
        if columna is None or nuevo[columna].reindex(meses).isna().any():
            raise ValueError(f"{variable}: la fuente no trae {', '.join(f'{m:%Y-%m}' for m in meses)}")
        comun = pd.concat([nuevo[columna].rename("x"), salida[variable].rename("y")], axis=1).dropna()
        comun = comun.drop(meses, errors="ignore")
        pendiente, ordenada = np.polyfit(comun["x"], comun["y"], 1)
        residuo = comun["y"] - (ordenada + pendiente * comun["x"])
        r2 = 1 - residuo.var() / comun["y"].var()
        if r2 < r2_minimo or pendiente <= 0:
            raise ValueError(f"{variable}: la fuente no es la serie del Excel (R² {r2:.6f})")
        salida.loc[meses, variable] = ordenada + pendiente * nuevo[columna].reindex(meses)
    return salida.reset_index()


def congelar(ruta: Path, fuentes: pd.DataFrame) -> dict:
    """Una sola vez, con el Excel del documento y las variables rehechas desde la fuente: verifica que el Excel
    reproduce sus hojas PCA, reconstruye ``RECONSTRUIDOS`` y estima las tres versiones en toda la muestra."""
    variables = leer_variables(ruta)
    hojas = {"principal": "PCA 15var", "reducida": "PCA Redux", "gt": "PCA GT"}
    publicados = {}
    for version, hoja in hojas.items():
        pca = pd.read_excel(ruta, sheet_name=hoja)
        pca["fecha"] = pd.to_datetime(pca["Fecha"]).dt.to_period("M").dt.to_timestamp()
        publicados[version] = pca.set_index("fecha")["Indice_incertidumbre_Z"]
    meses = publicados["principal"].index
    if not meses.equals(publicados["reducida"].index):
        raise ValueError("Las hojas PCA 15var y PCA Redux no tienen los mismos meses")
    muestra = variables[variables["fecha"].isin(meses.union(publicados["gt"].index))].reset_index(drop=True)
    corregida = muestra.set_index("fecha")
    corridos = terminos_corridos(ruta).set_index("fecha")
    corregida.loc[corridos.index, corridos.columns] = corridos
    corregida = corregida.reset_index()

    def estimar(datos: pd.DataFrame, meses_version: dict) -> tuple[dict, pd.DataFrame]:
        versiones = {}
        for version, columnas in VERSIONES.items():
            propia = datos[datos["fecha"].isin(meses_version[version])]
            if len(propia) != len(meses_version[version]) or propia[columnas].isna().any().any():
                raise ValueError(f"La muestra de la versión {version} no tiene todas sus variables en todos sus meses")
            versiones[version] = congelar_version(propia, columnas)
        referencia_datos = datos[["fecha"]].copy()
        for variable in TODAS:
            usan = [v for v, columnas in VERSIONES.items() if variable in columnas]
            referencia_datos[variable] = datos[variable].where(
                datos["fecha"].isin(set().union(*(set(meses_version[v]) for v in usan))))
        return versiones, referencia_datos

    def armar(versiones: dict, referencia_datos: pd.DataFrame) -> dict:
        return {
            "versiones": versiones,
            "referencia": {"fecha": [f"{f:%Y-%m-%d}" for f in referencia_datos["fecha"]],
                           **{v: [None if pd.isna(x) else float(x) for x in referencia_datos[v]] for v in TODAS}},
        }

    # 1. El Excel, tal cual, reproduce las hojas PCA del documento: así se sabe que se lo leyó bien.
    del_documento = armar(*estimar(muestra, {v: serie.index for v, serie in publicados.items()}))
    calculado = calcular(referencia(del_documento), del_documento).set_index("fecha")
    for version, serie in publicados.items():
        diferencia = (calculado[COLUMNA_INDICE[version]].reindex(serie.index) - serie).abs().max()
        if diferencia > 1e-9:
            raise ValueError(f"La versión {version} no reproduce la hoja {hojas[version]} (diferencia {diferencia})")
    # 2. Con los términos de GT de 2026 en su columna y el EPU de esos meses reconstruido, las tres versiones se
    #    estiman en toda la muestra.
    parametros = {
        "documento": DOCUMENTO,
        "muestra": {"desde": f"{meses.min():%Y-%m}", "hasta": f"{meses.max():%Y-%m}", "meses": len(meses)},
        "reconstruidos": {v: [m[:7] for m in meses_v] for v, meses_v in RECONSTRUIDOS.items()},
        "vueltos_a_su_columna": {"hoja": HOJA_GT, "meses": [m[:7] for m in MESES_2026], "variables": list(VARIABLES_GT)},
        **armar(*estimar(reconstruir(corregida, fuentes), {v: meses for v in VERSIONES})),
        "estimacion_del_excel": {
            version: {clave: p[clave] for clave in ("variables", "coeficientes", "varianza_pc1_pct")}
            for version, p in del_documento["versiones"].items()},
    }
    calculado = calcular(referencia(parametros), parametros).set_index("fecha")
    parametros["publicado"] = {
        version: {"fecha": [f"{f:%Y-%m-%d}" for f in serie.index], "z": serie.tolist()}
        for version, serie in ((v, calculado[COLUMNA_INDICE[v]].dropna()) for v in VERSIONES)}
    return parametros


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "congelar":
        sys.exit("Uso: python -m scrapers.semilla_IIEP_incertidumbre congelar <Variables Incertidumbre.xlsx>")
    from scrapers.iiep_incertidumbre_fuentes import variables as variables_de_la_fuente
    congelado = congelar(Path(sys.argv[2]), variables_de_la_fuente(refrescar=False))
    PARAMETROS.write_text(json.dumps(congelado, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(f"Escrito {PARAMETROS}")
