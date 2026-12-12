"""Transformaciones del índice de incertidumbre multidimensional del IIEP (sin red).

Mira, Montes Rojas y Fernández, «Dollars Left Untouched» (2026), anexo «Multidimensional
Uncertainty Index». Cada función va de los insumos crudos a ``x``, la transformación mensual previa al
z: ``x`` y el z de «Variables Procesadas» del Excel de los autores están unidos por una recta. El
reanclaje a la muestra del documento lo hace ``scrapers/scraper_IIEP_incertidumbre.py``.

Donde el Excel y el documento difieren, manda lo que reproduce los números del Excel (anotado en cada
función):

- Volatilidad del A3500 y del EMBI: el Excel toma el desvío móvil de 22 datos del logaritmo del nivel,
  no de sus variaciones.
- MERVAL: logaritmo del promedio mensual de la varianza diaria de Garman–Klass, sin ventana de 22
  días ni raíz.
- IPC: la variación mensual cruda, sin logaritmo.
- EPU: logaritmo de cada componente antes de estandarizarlo; mayo de 2022 de la prensa extranjera
  de Argentina vale 16,0 en el Excel, no el promedio de abril y junio.
- Tasas: en puntos porcentuales (el documento dice puntos básicos; el z no cambia).

Las series diarias del mercado local se llevan a la «grilla» del Excel: los días con dato de riesgo
país de Ámbito (hoja «Diaria»). El VIX también, así que no entran los feriados argentinos.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

VENTANA = 22
INICIO = pd.Timestamp("2002-12-01")
INICIO_GRILLA = pd.Timestamp("2002-12-02")

# Términos de Google Trends que entran al subíndice (columnas de la hoja «Mensual»).
TERMINOS_GT = (
    "incertidumbre", "que va a pasar", "ansiedad", "estres", "panico", "nervios", "ataque de panico",
    "conseguir trabajo", "que estudiar", "comprar dolares", "corralito", "devaluacion",
)

COLUMNAS_EPU = ("EPU_ARG_local", "EPU_ARG_foreign", "EPU_BRA_local", "EPU_BRA_foreign")
MESES_CERO_EPU = (pd.Timestamp("2005-08-01"), pd.Timestamp("2022-05-01"))
# El Excel usó 16,0 en mayo de 2022 (la hoja y el documento dicen el promedio de abril y junio: 51,25).
SUSTITUTOS_EPU_EXCEL = {pd.Timestamp("2022-05-01"): 16.0}
# Fin de la ventana de los z intermedios (componentes del EPU y términos de Trends): el último mes de la
# muestra del documento. Así un mes nuevo no mueve la historia de x (con la ventana abierta, el x de la
# historia cambia de forma no lineal, ~0,01 de z por mes agregado).
FIN_VENTANA_Z = pd.Timestamp("2026-04-01")


# ----------------------------------------------------------------------------- comunes

def zscore(serie: pd.Series, desde: object = None, hasta: object = None) -> pd.Series:
    """z con la media y el desvío muestral (ddof=1, el STDEV.S del Excel) de ``[desde, hasta]``."""
    base = serie.loc[desde:hasta].dropna()
    return (serie - base.mean()) / base.std(ddof=1)


def promedioMensual(diaria: pd.Series) -> pd.Series:
    """Promedio de cada mes calendario, con la fecha en el primer día del mes."""
    return diaria.dropna().sort_index().resample("MS").mean().dropna()


def grillaDiaria(embi: pd.Series, inicio: pd.Timestamp = INICIO_GRILLA) -> pd.DatetimeIndex:
    """Las fechas de la hoja «Diaria»: los días con riesgo país de Ámbito desde ``inicio``."""
    fechas = pd.DatetimeIndex(embi.dropna().index).unique().sort_values()
    return fechas[fechas >= inicio]


def alinear(serie: pd.Series, grilla: pd.DatetimeIndex) -> pd.Series:
    """La serie solo en los días de la grilla (el BUSCARV del Excel), sin faltantes."""
    return serie.dropna().sort_index().reindex(grilla).dropna()


def desvioMovil(base: pd.Series, ventana: int = VENTANA) -> pd.Series:
    """Desvío muestral móvil de ``ventana`` observaciones (STDEV.S de las últimas 22 filas)."""
    return base.dropna().rolling(ventana, min_periods=ventana).std(ddof=1).dropna()


# ----------------------------------------------------------------------------- BCRA y Ámbito

def xVolA3500(a3500: pd.Series, grilla: pd.DatetimeIndex) -> pd.Series:
    """ln del promedio mensual, en los días de la grilla, del desvío móvil del ln del nivel del A3500.

    El desvío corre sobre la serie completa del BCRA (desde marzo de 2002), no sobre la grilla.
    El documento dice «variaciones logarítmicas»; el Excel usa el nivel (error 1e-9 contra su columna).
    """
    desvio = desvioMovil(np.log(a3500.dropna().sort_index()))
    return np.log(promedioMensual(alinear(desvio, grilla)))


def xVolBlue(blue: pd.Series, grilla: pd.DatetimeIndex) -> pd.Series:
    """ln del promedio mensual del desvío móvil de las variaciones logarítmicas del blue en la grilla."""
    return np.log(promedioMensual(desvioMovil(np.log(alinear(blue, grilla)).diff())))


def xBrecha(blue: pd.Series, a3500: pd.Series, grilla: pd.DatetimeIndex) -> pd.Series:
    """Promedio mensual de ln(1 + brecha) = ln(blue / A3500), en los días de la grilla con los dos datos."""
    cociente = (alinear(blue, grilla) / alinear(a3500, grilla)).dropna()
    return promedioMensual(np.log(cociente))


def xVolTasa(tasa: pd.Series, grilla: pd.DatetimeIndex) -> pd.Series:
    """ln del promedio mensual del desvío móvil de las diferencias diarias de la tasa (BAIBAR, BADLAR)."""
    return np.log(promedioMensual(desvioMovil(alinear(tasa, grilla).diff())))


def xEmbi(embi: pd.Series) -> pd.Series:
    """Promedio mensual del ln del riesgo país diario (el ln va antes del promedio)."""
    return promedioMensual(np.log(embi.dropna()))


def xVolEmbi(embi: pd.Series) -> pd.Series:
    """ln del promedio mensual del desvío móvil del ln del nivel del riesgo país.

    El documento dice «variaciones logarítmicas» (con ellas el R² contra el Excel es 0,75).
    """
    return np.log(promedioMensual(desvioMovil(np.log(embi.dropna().sort_index()))))


def xVix(vix: pd.Series, grilla: pd.DatetimeIndex) -> pd.Series:
    """ln del promedio mensual del VIX en los días de la grilla (hábiles argentinos)."""
    return np.log(promedioMensual(vix[vix.index.isin(grilla)]))


# ----------------------------------------------------------------------------- MERVAL

def garmanKlass(ohlc: pd.DataFrame) -> pd.Series:
    """Varianza diaria de Garman–Klass: 0,5·ln(H/L)² − (2·ln 2 − 1)·ln(C/O)².

    Solo usa razones del mismo día: el cambio de base o de índice no la afecta.
    """
    o, h, l, c = (ohlc[k].astype(float) for k in ("open", "high", "low", "close"))
    validos = (o > 0) & (h > 0) & (l > 0) & (c > 0)
    with np.errstate(divide="ignore", invalid="ignore"):
        varianza = 0.5 * np.log(h / l) ** 2 - (2 * np.log(2) - 1) * np.log(c / o) ** 2
    return varianza.where(validos).dropna()


def depurarOhlc(ohlc: pd.DataFrame, tope: float = 1.5) -> pd.DataFrame:
    """Para el OHLC de Ámbito: saca los días con un máximo o mínimo absurdo y pone de apertura el cierre
    del día anterior (desde junio de 2026 Ámbito publica la apertura igual al mínimo).

    En la historia del Excel la apertura coincide con el cierre anterior en el 93 al 99 % de los días
    desde 2018; con esta sustitución el x mensual da R² 0,998 contra el del Excel en 2019–2026.
    """
    ohlc = ohlc.sort_index()
    alto = ohlc[["open", "close"]].max(axis=1) * tope
    bajo = ohlc[["open", "close"]].min(axis=1) / tope
    malos = (ohlc["high"] > alto) | (ohlc["low"] < bajo) | (ohlc <= 0).any(axis=1)
    limpio = ohlc[~malos].copy()
    limpio["open"] = limpio["close"].shift(1)
    return limpio.dropna()


def xMerval(historia: pd.Series, ohlc_nuevo: pd.DataFrame, minimo_dias: int = 8) -> pd.Series:
    """ln del promedio mensual de la varianza de Garman–Klass.

    ``historia``: el promedio mensual del Excel congelado (hasta su último mes completo). Los meses
    posteriores salen de ``ohlc_nuevo`` (Ámbito y, desde que se dejó de publicar el S&P Merval, el
    MSCI MERVAL de BYMA), solo si tienen al menos ``minimo_dias`` días: la foto diaria de BYMA se
    acumula desde que corre el colector y un mes con un par de días no es un promedio mensual. El
    documento habla de una ventana de 22 días; el Excel no la usa.
    """
    if len(ohlc_nuevo):
        varianza = garmanKlass(ohlc_nuevo)
        dias = varianza.resample("MS").count()
        nuevo = promedioMensual(varianza)[lambda s: dias.reindex(s.index) >= minimo_dias]
    else:
        nuevo = pd.Series(dtype=float, index=pd.DatetimeIndex([]))
    nuevo = nuevo[nuevo.index > historia.index.max()]
    return np.log(pd.concat([historia, nuevo]).sort_index())


# ----------------------------------------------------------------------------- UTDT y EPU

def xConfianza(nivel: pd.Series) -> pd.Series:
    """ICC o ICG con el signo invertido: menos confianza, más incertidumbre."""
    return -nivel.loc[INICIO:].dropna()


def rellenarCerosEpu(serie: pd.Series, meses: tuple[pd.Timestamp, ...] = MESES_CERO_EPU) -> pd.Series:
    """Reemplaza cada mes indicado que valga 0 por el promedio del mes anterior y el siguiente."""
    salida = serie.copy()
    for mes in meses:
        if mes in salida.index and salida.loc[mes] == 0:
            posicion = salida.index.get_loc(mes)
            salida.iloc[posicion] = (salida.iloc[posicion - 1] + salida.iloc[posicion + 1]) / 2
    return salida


def xEpu(epu: pd.DataFrame, sustitutos: dict[pd.Timestamp, float] | None = None) -> pd.Series:
    """6/7 · (2/3 zArgLocal + 1/3 zArgExtranjera) + 1/7 · (lo mismo para Brasil).

    Cada z es el del ln del componente, con media y desvío de 2002-12 a ``FIN_VENTANA_Z`` (el ln no figura
    en la hoja ni en el documento, pero sin él no se reproducen los z del Excel). Por omisión, los sustitutos del
    Excel (``SUSTITUTOS_EPU_EXCEL``).
    """
    tabla = epu.loc[INICIO:, list(COLUMNAS_EPU)].dropna(how="any").copy()
    tabla["EPU_ARG_foreign"] = rellenarCerosEpu(tabla["EPU_ARG_foreign"])
    for mes, valor in (SUSTITUTOS_EPU_EXCEL if sustitutos is None else sustitutos).items():
        if mes in tabla.index:
            tabla.loc[mes, "EPU_ARG_foreign"] = valor
    if (tabla <= 0).any().any():
        raise ValueError("EPU con valores no positivos: no se puede tomar el logaritmo")
    z = {c: zscore(np.log(tabla[c]), hasta=FIN_VENTANA_Z) for c in COLUMNAS_EPU}
    argentina = z["EPU_ARG_local"] * (2 / 3) + z["EPU_ARG_foreign"] * (1 / 3)
    brasil = z["EPU_BRA_local"] * (2 / 3) + z["EPU_BRA_foreign"] * (1 / 3)
    return argentina * (6 / 7) + brasil * (1 / 7)


# ----------------------------------------------------------------------------- Google Trends

# Debajo de esto, el empalme de un término de Google Trends se avisa (entre dos descargas se vio 0,71).
R2_MINIMO_EMPALME = 0.6


def empalmarTrends(historia: pd.Series, nueva: pd.Series, meses: int = 60) -> pd.Series:
    """Lleva una descarga nueva de un término a la escala de la historia y la usa después de ella.

    Trends reescala cada consulta a su máximo y muestrea: recalcular todo con la descarga nueva mueve la
    historia (R² 0,83 contra el Excel). Por eso los meses nuevos se multiplican por la razón (MCO sin
    constante, que conserva el cero) estimada en los últimos ``meses`` en común: el promedio de los z
    queda con R² 0,99999 contra el del Excel (por término, entre 0,986 y 0,999, por el muestreo).
    """
    comunes = pd.concat([historia, nueva], axis=1, keys=["h", "n"]).dropna().iloc[-meses:]
    if comunes.empty or float((comunes["n"] ** 2).sum()) == 0:
        return historia.copy()
    razon = float((comunes["h"] * comunes["n"]).sum() / (comunes["n"] ** 2).sum())
    residuo = comunes["h"] - razon * comunes["n"]
    r2 = 1 - float((residuo ** 2).sum()) / float(((comunes["h"] - comunes["h"].mean()) ** 2).sum() or 1.0)
    if len(comunes) >= 24 and r2 < R2_MINIMO_EMPALME:
        # El muestreo de Trends puede cambiar mucho una descarga: la razón sigue, pero queda avisado.
        print(f"AVISO incertidumbre: el empalme de Google Trends «{nueva.name}» es flojo (R² {r2:.2f} en los "
              f"últimos {len(comunes)} meses)", flush=True)
    ultimo = historia.dropna().index.max()
    return pd.concat([historia.loc[:ultimo], razon * nueva.loc[nueva.index > ultimo]]).sort_index()


def xGoogleTrends(terminos: pd.DataFrame, minimo_terminos: int | None = None) -> pd.Series:
    """Promedio simple, mes a mes, del z de cada término (media y desvío hasta ``FIN_VENTANA_Z``).

    El Excel no vuelve a estandarizar el promedio (la hoja y el documento dicen que sí): «GT (Z)» es
    exactamente el promedio de los doce z. Un mes entra solo si tiene al menos ``minimo_terminos``
    términos (por omisión, todos los de la tabla).
    """
    tabla = terminos.loc[INICIO:].astype(float)
    z = tabla.apply(zscore, hasta=FIN_VENTANA_Z)
    minimo = tabla.shape[1] if minimo_terminos is None else minimo_terminos
    return z.mean(axis=1).where(z.notna().sum(axis=1) >= minimo).dropna()


# ----------------------------------------------------------------------------- IPC y UC-SV

def variacionMensual(indice: pd.Series) -> pd.Series:
    """Variación mensual (tanto por uno) de un índice de precios mensual."""
    indice = indice.sort_index().astype(float)
    return (indice / indice.shift(1) - 1.0).dropna()


def empalmarIpc(historia: pd.Series, indec: pd.Series) -> pd.Series:
    """La historia del Excel hasta su último mes y la variación del INDEC (nacional) desde el siguiente."""
    return pd.concat([historia, indec[indec.index > historia.index.max()]]).sort_index()


@dataclass(frozen=True, slots=True)
class ParametrosUcsv:
    """Parámetros de la aproximación UC-SV, calibrados contra «Incertidumbre IPC» del Excel.

    Los valores iniciales son relativos a la media y la varianza muestral de los primeros
    ``meses_inicio`` meses: el «período de inicialización de 24 meses (hasta nov04)» que anota el Excel.
    """

    lambda_eps: float = 0.8939038205413856
    lambda_eta: float = 0.9815027463116057
    tope: float = 4.64552360338449
    meses_inicio: int = 24
    factor_s2e0: float = 1.6473774513256145
    factor_s2n0: float = 0.067739758276508
    factor_p0: float = 0.29560918145141823
    desplazamiento_tau0: float = 0.0016608483


def filtrarUcsv(variacion: pd.Series, parametros: ParametrosUcsv = ParametrosUcsv()) -> pd.DataFrame:
    """Aproximación recursiva al UC-SV de Stock y Watson (2007), filtrada: en t usa solo hasta t.

    π_t = τ_t + ε_t, τ_t = τ_{t−1} + η_t. Kalman de nivel local con las varianzas de ε y η
    actualizadas por suavizado exponencial del error de pronóstico (recortado a ±tope·√F), repartido
    según el peso de cada componente. Devuelve la tendencia, las dos varianzas y el desvío esperado de
    π_{t+1}, √(σ²_ε + σ²_η).
    """
    y = variacion.astype(float).to_numpy()
    if len(y) < parametros.meses_inicio:
        raise ValueError(f"hacen falta al menos {parametros.meses_inicio} meses para inicializar")
    v0 = float(np.var(y[:parametros.meses_inicio], ddof=1))
    tau = float(np.mean(y[:parametros.meses_inicio])) + parametros.desplazamiento_tau0
    s2e, s2n = parametros.factor_s2e0 * v0, parametros.factor_s2n0 * v0
    p_estado = parametros.factor_p0 * v0
    salida = np.empty((len(y), 3))
    for t, pi_t in enumerate(y):
        p_pred = p_estado + s2n
        f = p_pred + s2e
        error = pi_t - tau
        ganancia = p_pred / f
        tau += ganancia * error
        p_estado = (1.0 - ganancia) * p_pred
        limite = parametros.tope * np.sqrt(f)
        e2 = min(max(error, -limite), limite) ** 2
        s2e, s2n = (parametros.lambda_eps * s2e + (1.0 - parametros.lambda_eps) * e2 * s2e / f,
                    parametros.lambda_eta * s2n + (1.0 - parametros.lambda_eta) * e2 * s2n / f)
        salida[t] = (tau, s2e, s2n)
    tabla = pd.DataFrame(salida, index=variacion.index, columns=["tendencia", "s2_eps", "s2_eta"])
    tabla["desvio_pronostico"] = np.sqrt(tabla["s2_eps"] + tabla["s2_eta"])
    return tabla


def xUcsv(variacion: pd.Series, parametros: ParametrosUcsv = ParametrosUcsv()) -> pd.Series:
    """ln del desvío esperado de la inflación del mes siguiente."""
    return np.log(filtrarUcsv(variacion, parametros)["desvio_pronostico"])


def filtrarUcsvParticulas(variacion: pd.Series, gamma: float = 0.07, particulas: int = 5000,
                          semilla: int = 12345, meses_inicio: int = 24) -> pd.DataFrame:
    """El UC-SV completo de Stock y Watson (2007), con filtro de partículas (Rao-Blackwell para τ).

    ln σ²_ε y ln σ²_η son paseos aleatorios con desvío ``gamma``. De referencia: contra el Excel da
    R² entre 0,91 y 0,955 según ``gamma``; la aproximación recursiva (``filtrarUcsv``), 0,9997.
    """
    rng = np.random.default_rng(semilla)
    y = variacion.astype(float).to_numpy()
    v0 = float(np.var(y[:meses_inicio], ddof=1))
    he = np.log(v0 / 2) + rng.normal(0, 1, particulas)
    hn = np.log(v0 / 2) + rng.normal(0, 1, particulas)
    media = np.full(particulas, float(np.mean(y[:meses_inicio])))
    p_estado = np.full(particulas, v0)
    ajuste = np.exp(gamma ** 2 / 2)
    salida = np.empty((len(y), 2))
    for t, pi_t in enumerate(y):
        he = he + gamma * rng.normal(size=particulas)
        hn = hn + gamma * rng.normal(size=particulas)
        p_pred = p_estado + np.exp(hn)
        f = p_pred + np.exp(he)
        error = pi_t - media
        log_peso = -0.5 * (np.log(f) + error * error / f)
        peso = np.exp(log_peso - log_peso.max())
        peso /= peso.sum()
        ganancia = p_pred / f
        media = media + ganancia * error
        p_estado = (1 - ganancia) * p_pred
        u = (rng.random() + np.arange(particulas)) / particulas
        elegidas = np.minimum(np.searchsorted(np.cumsum(peso), u), particulas - 1)
        he, hn, media, p_estado = he[elegidas], hn[elegidas], media[elegidas], p_estado[elegidas]
        salida[t] = (media.mean(), np.mean((np.exp(he) + np.exp(hn)) * ajuste))
    tabla = pd.DataFrame(salida, index=variacion.index, columns=["tendencia", "varianza_pronostico"])
    tabla["desvio_pronostico"] = np.sqrt(tabla["varianza_pronostico"])
    return tabla
