"""Dimensiones de cada serie: cómo está medida (``docs/taxonomia.md``, «Dimensiones»).

Se calculan acá, sobre el nombre y la unidad que ya fijó la taxonomía y los campos de la
fuente; nunca en un scraper. Son idempotentes y no cortan la corrida: lo que no se puede
asignar queda «Sin clasificar» y la revisión lo cuenta.

Cada regla es una fila de una tabla. Para corregir una asignación se cambia la fila.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

SIN_CLASIFICAR = "Sin clasificar"
NO_APLICA = "No aplica"

COLUMNAS = (
    "Transformación", "Tipo de medida", "Ajuste", "Base de precios", "Moneda", "Escala",
    "Base del índice", "Nivel geográfico", "Geografía",
)

TRANSFORMACIONES = ("Nivel", "Variación mensual", "Variación trimestral", "Variación interanual",
                    "Variación acumulada", "Otra variación", "Incidencia", "Acumulado")
TIPOS = ("Índice", "Saldo", "Flujo", "Tasa", "Porcentaje del PIB", "Participación", "Precio",
         "Cantidad", "Cociente", "Otro")
AJUSTES = ("Original", "Desestacionalizada", "Tendencia-ciclo")
BASES_DE_PRECIOS = ("Corrientes", "Constantes", "Deflactado", NO_APLICA)
MONEDAS = ("Moneda nacional", "Dólares", "Otra moneda", NO_APLICA)
ESCALAS = ("Unidades", "Miles", "Millones", "Miles de millones", NO_APLICA)
NIVELES_GEOGRAFICOS = ("Total país", "Región", "Provincia", "Aglomerado", "País", "Mundo y bloques")

# Valoración (columna anterior, por compatibilidad) según la base de precios.
VALORACION = {"Corrientes": "Precios corrientes", "Constantes": "Precios constantes",
              "Deflactado": "Precios constantes", NO_APLICA: "No aplica", SIN_CLASIFICAR: "No informado"}


def _plano(texto: str) -> str:
    texto = unicodedata.normalize("NFKD", texto or "").encode("ascii", "ignore").decode()
    return " ".join(texto.casefold().split())


# --- La medida entre paréntesis del nombre ----------------------------------

# Cada parte de la medida (separada por coma) -> transformación.
TRANSFORMACION_POR_MEDIDA = (
    (r"^var\. % mensual$|^variacion mensual$", "Variación mensual"),
    (r"^var\. % trimestral$", "Variación trimestral"),
    (r"^var\. % interanual$|^variacion interanual$", "Variación interanual"),
    (r"^var\. % acumulada", "Variación acumulada"),
    (r"^var\. %|^variacion diaria$", "Otra variación"),
    (r"^incidencia", "Incidencia"),
    (r"^acumulado", "Acumulado"),
)
AJUSTE_POR_MEDIDA = ((r"^desestacionalizad", "Desestacionalizada"), (r"^tendencia-ciclo", "Tendencia-ciclo"))
TIPO_POR_MEDIDA = (
    (r"^% del pib|^precios constantes, % del pib", "Porcentaje del PIB"),
    (r"^% (del|de la|de los|de las) |^% anualizado", "Participación"),
    (r"^saldo", "Saldo"),
    (r"^(entradas netas|transacciones financieras|revalorizaciones|otras variaciones de volumen|"
     r"efecto precio|efecto tipo de cambio|monto operado)", "Flujo"),
    (r"^(tna|tea|tasa |rendimiento)", "Tasa"),
    (r"^(cotizacion|valor tecnico)", "Precio"),
    (r"^(cantidad|toneladas|superficie sembrada|uteq)", "Cantidad"),
    (r"^(duracion modificada|vida promedio|plazo promedio)", "Otro"),
)


def medida_del_nombre(nombre: str) -> tuple[str, ...]:
    """Las partes de la medida que lleva el nombre al final, entre paréntesis."""
    hallado = re.search(r"\(([^()]*)\)\s*$", nombre or "")
    if not hallado:
        return ()
    return tuple(_plano(parte) for parte in hallado.group(1).split(","))


def _primera(tabla, partes) -> str | None:
    for parte in partes:
        for patron, valor in tabla:
            if re.search(patron, parte):
                return valor
    return None


# --- La unidad ---------------------------------------------------------------

_MONEDA_NACIONAL = r"\b(pesos?|australes?|moneda nacional|moneda de cada epoca)\b|\$(?!s)"
_DOLARES = r"\b(dolar(es)?|us\$|u\$s|usd)\b|us\$"
_OTRA_MONEDA = r"\b(reales|euros?|yuan(es)?|cny)\b"
_MONETARIA = f"{_MONEDA_NACIONAL}|{_DOLARES}|{_OTRA_MONEDA}"


def _es_precio_unitario(unidad: str) -> bool:
    """«Pesos por kg», «US$ por tonelada», «Pesos por US$»: precio de una unidad de algo."""
    return bool(re.search(_MONETARIA, unidad) and re.search(r"\bpor\b", unidad)
                and not re.search(r"por cada 100", unidad))


def moneda(unidad: str, partes: tuple[str, ...]) -> str:
    unidad = _plano(unidad)
    if any("expresados en pesos" in parte or parte == "en pesos" or "en pesos equivalentes" in parte
           for parte in partes):
        return "Moneda nacional"
    if any(parte.startswith("en dolares") or parte.endswith("en dolares") or parte == "cotizacion en dolares"
           for parte in partes):
        return "Dólares"
    if not unidad:
        return SIN_CLASIFICAR
    # En un tipo de cambio («Pesos por US$») la moneda es la del precio, la primera.
    primera = re.split(r"\bpor\b", unidad)[0]
    for patron, valor in ((_DOLARES, "Dólares"), (_MONEDA_NACIONAL, "Moneda nacional"), (_OTRA_MONEDA, "Otra moneda")):
        if re.search(patron, primera):
            return valor
    if re.search(r"\bpor\b", unidad) and re.search(_MONETARIA, unidad):
        return "Moneda nacional" if re.search(_MONEDA_NACIONAL, unidad) else "Dólares"
    return NO_APLICA


def escala(unidad: str) -> str:
    unidad = _plano(unidad)
    if not unidad:
        return SIN_CLASIFICAR
    if re.match(r"(indice|%|proporcion|coeficiente|cociente|desvios|puntaje|puntos|tasa|°c|anos|dias|indicador 0/1)", unidad):
        return NO_APLICA
    if unidad.startswith("miles de millones"):
        return "Miles de millones"
    if unidad.startswith("millones"):
        return "Millones"
    if unidad.startswith("miles"):
        return "Miles"
    if _es_precio_unitario(unidad) or "por cada 100" in unidad:
        return NO_APLICA
    return "Unidades"


_MESES = {"enero": "ene", "febrero": "feb", "marzo": "mar", "abril": "abr", "mayo": "may", "junio": "jun",
          "julio": "jul", "agosto": "ago", "septiembre": "sep", "octubre": "oct", "noviembre": "nov",
          "diciembre": "dic"}


_MESES_CORTOS = {m[:3]: m[:3] for m in ("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
                                          "septiembre", "octubre", "noviembre", "diciembre")} | {"set": "sep"}
_BASE_EN_TEXTO = (
    re.compile(r"base\s*100\s*=\s*([a-z]{3})[a-z]*[\s.-]*(\d{2,4})\b"),
    re.compile(r"base\s*:?\s*([a-z]{3})[a-z]*[\s.-]*(?:de\s+)?(\d{4})\s*(?:=\s*100)?"),
    re.compile(r"base\s*:?\s*()(\d{4})\s*(?:=\s*100)?\b"),
    re.compile(r"\b()((?:19|20)\d{2})\s*=\s*100\b"),
)


# Hojas cuya base no está escrita en ningún campo de la serie (IPC del INDEC).
BASE_POR_TEXTO = (
    ("indices ipc cobertura nacional", "dic-2016=100"),
    ("ipc gba abril 2016-mayo 2017", "abr-2016=100"),
)


def base_en_texto(texto: str) -> str:
    """Base de un índice dicha en el texto de la fuente («base diciembre 2016=100», «Índice base 100 = Ene-09»)."""
    texto = _plano(texto)
    for clave, base in BASE_POR_TEXTO:
        if clave in texto:
            return base
    for patron in _BASE_EN_TEXTO:
        hallado = patron.search(texto)
        if not hallado:
            continue
        mes, anio = hallado.groups()
        if mes and mes not in _MESES_CORTOS:
            continue
        if len(anio) == 2:
            anio = ("19" if int(anio) > 50 else "20") + anio
        return f"{_MESES_CORTOS[mes]}-{anio}=100" if mes else f"{anio}=100"
    return ""


def base_del_indice(unidad: str) -> str:
    texto = " ".join((unidad or "").split())
    hallado = re.search(r"(?:índice|indice|coeficiente)\s*(?:base\s*)?\(?([^()]*?=\s*1(?:00)?)\)?$", texto, re.I)
    if not hallado:
        return ""
    base = re.sub(r"\s*=\s*", "=", hallado.group(1).strip())
    for largo, corto in _MESES.items():
        base = re.sub(rf"\b{largo}\s+(\d{{4}})", rf"{corto}-\1", base, flags=re.I)
    return base


# --- Tipo de medida y base de precios por indicador --------------------------

# Indicadores cuyas magnitudes monetarias son saldos (stocks); el resto, flujos.
INDICADORES_SALDO = frozenset({
    "Balance del BCRA", "Base monetaria", "Agregados monetarios", "Depósitos", "Préstamos",
    "Reservas internacionales", "Posición de inversión internacional", "Deuda externa",
    "Situación patrimonial del sistema financiero", "Instrumentos del BCRA", "Encajes",
    "Fondos comunes de inversión", "Tasas y montos de depósitos", "Inversión extranjera directa (BCRA)",
    "Indicadores del sistema financiero",
})
# Indicadores cuyas magnitudes monetarias son precios (por unidad, por persona).
INDICADORES_PRECIO = frozenset({
    "Canastas básicas", "Precios FOB oficiales", "Precios de cigarrillos",
    "Precios internacionales de productos básicos", "Tipo de cambio nominal", "Títulos públicos",
    "Remuneraciones del empleo registrado", "RIPTE", "Salario mínimo y haberes", "Salarios industriales",
    "Distribución del ingreso", "Dólar futuro", "Coeficientes de actualización", "IPC",
})
# (indicador, cobertura) -> tipo de medida, antes que las listas por indicador.
TIPO_POR_COBERTURA = {
    ("Inversión extranjera directa (BCRA)", "Flujos"): "Flujo",
    ("Inversión extranjera directa (BCRA)", "Renta"): "Flujo",
    ("Base monetaria", "Factores de explicación"): "Flujo",
    ("Reservas internacionales", "Variación diaria"): "Flujo",
    ("Cronología del ciclo económico", ""): "Otro",   # 1 = recesión, 0 = expansión
}
# Partes del nombre que dicen el tipo de medida, antes que las listas por indicador.
TIPO_POR_NOMBRE = (
    (r"por metro cuadrado|por m2|por operacion|por boca", "Cociente"),
    (r"^precio promedio", "Precio"),
)
# Indicadores cuyas series de nivel son flujos: sus variaciones se miden sobre un flujo.
INDICADORES_FLUJO = frozenset({
    "PIB", "Recaudación tributaria", "Intercambio comercial argentino", "Ventas en supermercados",
    "Ventas en autoservicios mayoristas", "Ventas en centros de compras", "Balanza de pagos",
    "Cuenta ahorro-inversión-financiamiento (base caja)", "Cuenta ahorro-inversión-financiamiento (base devengado)",
    "Informe mensual de ingresos y gastos (IMIG)", "Gasto público consolidado", "Balance cambiario",
})
# Variables del REM según lo que miden (la segunda parte del nombre).
TIPO_REM = {"pib": "Flujo", "exportaciones": "Flujo", "importaciones": "Flujo",
            "resultado primario del sector publico no financiero": "Flujo", "tipo de cambio nominal": "Precio",
            "tasa de interes": "Tasa", "tasa de desocupacion abierta": "Tasa", "ipc": "Índice", "ipc nucleo": "Índice"}
# Indicadores cuyos porcentajes son tasas (y no participaciones).
INDICADORES_TASA = frozenset({
    "Tasas del mercado de trabajo (EPH)", "Pobreza e indigencia", "Tasas de interés", "Mercado de call y pases",
    "Tasas y montos de depósitos", "Rendimiento de los bonos del Tesoro de Estados Unidos",
    "Tasas de interés internacionales", "Expectativas", "Rentabilidad del sistema financiero",
    "Utilización de la capacidad instalada", "Instrumentos del BCRA", "Títulos públicos", "Ocupación hotelera",
    "Encajes", "Coeficientes de actualización", "Riesgo país", "Brasil",
})

# Indicadores con series que la fuente publica sin unidad: tipo de medida que se les da.
TIPO_SIN_UNIDAD = {"Índices bursátiles": "Índice", "Brasil": "Índice", "Salarios industriales": "Precio"}
# Indicadores armados con componentes desestacionalizados: no hay otra versión, así que no lo dice ni
# el nombre ni la unidad (índices compuestos del CICEc y sus difusiones).
INDICADORES_DESESTACIONALIZADOS = frozenset({"ICA-ARG", "ILA-ARG", "Índice de difusión del ciclo"})
# Ajuste que dice la unidad (la actividad provincial se arma con letras desestacionalizadas).
_AJUSTE_EN_UNIDAD = ((r"desestacionalizad", "Desestacionalizada"), (r"tendencia-ciclo", "Tendencia-ciclo"))

_CONSTANTE = re.compile(
    r"precios? constantes?|pesos? constantes?|moneda constante|valores? constantes?|"
    r"a precios de (?:19|20)\d{2}|volumen encadenado|\b(?:pib|vab|vbp) real\b")
_DE_ANIO = re.compile(r"\bde (?:19|20)\d{2}\b")
# «Real» de un concepto deflactado (salario real), no de «inversión real» ni «garantía real».
_REAL = re.compile(r"\b(?:salario|salarios|remuneracion|remuneraciones|ingreso|ingresos|haber|haberes|"
                   r"jubilacion|consumo|gasto)(?: \w+)? reales?\b|deflactad")
_CORRIENTE = re.compile(r"precios? corrientes?|pesos? corrientes?|moneda corriente|valores? corrientes?")


@dataclass(frozen=True)
class Medicion:
    transformacion: str
    tipo: str
    ajuste: str
    base_precios: str
    moneda: str
    escala: str
    base_indice: str

    def valoracion(self) -> str:
        return VALORACION[self.base_precios]


def medir(nombre: str, unidad: str, indicador: str, contexto: str = "", cobertura: str = "") -> Medicion:
    """Dimensiones de medida de una serie, desde su nombre, su unidad y su indicador.

    ``contexto``: texto de la fuente (nombre de origen, descripción, título del dataset) que
    sólo se usa para reconocer precios constantes.
    """
    partes = medida_del_nombre(nombre)
    unidad_plana = _plano(unidad)
    transformacion = _primera(TRANSFORMACION_POR_MEDIDA, partes) or "Nivel"
    ajuste = (_primera(AJUSTE_POR_MEDIDA, partes) or _primera(_AJUSTE_EN_UNIDAD, (unidad_plana,))
              or ("Desestacionalizada" if indicador in INDICADORES_DESESTACIONALIZADOS else "Original"))
    la_moneda = moneda(unidad, partes)
    monetaria = la_moneda in ("Moneda nacional", "Dólares", "Otra moneda")

    tipo = _primera(TIPO_POR_MEDIDA, partes)
    if tipo is None and indicador == "Títulos públicos" and any(p.startswith(("valor nominal", "valor de mercado")) for p in partes):
        tipo = "Precio"
    if tipo is None and transformacion == "Nivel":
        tipo = TIPO_POR_COBERTURA.get((indicador, cobertura)) or _primera(TIPO_POR_NOMBRE, (_plano(nombre).split(" · ")[0], _plano(nombre)))
    if not unidad_plana and indicador in TIPO_SIN_UNIDAD:
        tipo = TIPO_SIN_UNIDAD[indicador]
        la_moneda = "Moneda nacional" if tipo == "Precio" else NO_APLICA
        monetaria = tipo == "Precio"
    if tipo is None:
        if unidad_plana.startswith(("indice", "coeficiente (")):
            tipo = "Índice"
        elif unidad_plana.startswith("% del pib"):
            tipo = "Porcentaje del PIB"
        elif unidad_plana.startswith(("% nominal anual", "tasa")) or unidad_plana.startswith("puntos basicos"):
            tipo = "Tasa"
        elif unidad_plana.startswith(("cociente", "coeficiente")) or "por cada 100" in unidad_plana:
            tipo = "Cociente" if "por cada 100" not in unidad_plana else "Precio"
        elif unidad_plana.startswith(("%", "proporcion", "% del")):
            tipo = "Tasa" if indicador in INDICADORES_TASA else "Participación"
        elif _es_precio_unitario(unidad_plana):
            tipo = "Precio"
        elif monetaria:
            if indicador in INDICADORES_PRECIO:
                tipo = "Precio"
            elif indicador in INDICADORES_SALDO:
                tipo = "Saldo"
            else:
                tipo = "Flujo"
        elif unidad_plana.startswith(("anos", "dias", "desvios", "puntaje", "°c")):
            tipo = "Otro"
        elif unidad_plana:
            tipo = "Cantidad"
        else:
            tipo = SIN_CLASIFICAR
    if transformacion != "Nivel" and tipo in ("Participación", "Tasa") and unidad_plana.startswith(("%", "proporcion")):
        # Una variación porcentual no es una tasa ni una participación: el tipo es el de la serie de nivel.
        tipo = _tipo_del_nivel(nombre, indicador, cobertura)

    contexto_plano = _plano(" ".join((nombre, unidad, contexto)))
    if any(parte.startswith("precios constantes") for parte in partes) or _DE_ANIO.search(unidad_plana) and monetaria:
        base = "Constantes"
    elif tipo in ("Tasa", "Participación", "Porcentaje del PIB", "Cociente"):
        base = NO_APLICA
    elif monetaria or tipo == "Flujo" and la_moneda != NO_APLICA:
        # Constantes sólo si la fuente lo dice y no dice también «corrientes» (un cuadro con las dos).
        if _CONSTANTE.search(contexto_plano) and not _CORRIENTE.search(contexto_plano):
            base = "Constantes"
        elif _REAL.search(_plano(nombre)):
            base = "Deflactado"
        else:
            base = "Corrientes"
    else:
        base = NO_APLICA
    la_escala = escala(unidad)
    if not unidad_plana and indicador in TIPO_SIN_UNIDAD:
        la_escala = "Unidades" if tipo == "Precio" else NO_APLICA
    base_indice = ""
    if tipo == "Índice" or unidad_plana.startswith(("indice", "coeficiente")):
        base_indice = base_del_indice(unidad)
        if not base_indice and transformacion == "Nivel" and unidad_plana.startswith("indice"):
            base_indice = base_en_texto(contexto)
    return Medicion(transformacion, tipo, ajuste, base, la_moneda, la_escala, base_indice)


def _tipo_del_nivel(nombre: str, indicador: str, cobertura: str) -> str:
    """Tipo de medida de la serie de nivel de la que sale una variación."""
    if indicador == "Expectativas":
        partes = _plano(nombre).split(" · ")
        variable = re.sub(r"\s*\(.*$", "", partes[1]) if len(partes) > 1 else ""
        return TIPO_REM.get(variable, "Índice")
    if (indicador, cobertura) in TIPO_POR_COBERTURA:
        return TIPO_POR_COBERTURA[(indicador, cobertura)]
    if indicador in INDICADORES_SALDO:
        return "Saldo"
    if indicador in INDICADORES_PRECIO - {"IPC"}:
        return "Precio"
    if indicador in INDICADORES_FLUJO:
        return "Flujo"
    return "Índice"


# --- Geografía ---------------------------------------------------------------

PROVINCIAS = (
    "Ciudad Autónoma de Buenos Aires", "Buenos Aires", "Catamarca", "Chaco", "Chubut", "Córdoba", "Corrientes",
    "Entre Ríos", "Formosa", "Jujuy", "La Pampa", "La Rioja", "Mendoza", "Misiones", "Neuquén", "Río Negro",
    "Salta", "San Juan", "San Luis", "Santa Cruz", "Santa Fe", "Santiago del Estero", "Tierra del Fuego",
    "Tucumán",
)
ALIAS_PROVINCIAS = {"CABA": "Ciudad Autónoma de Buenos Aires", "Capital Federal": "Ciudad Autónoma de Buenos Aires",
                    "Tierra del Fuego, Antártida e Islas del Atlántico Sur": "Tierra del Fuego",
                    "Provincia de Buenos Aires": "Buenos Aires", "Provincia de Buenos Aires (total)": "Buenos Aires",
                    "Resto de Buenos Aires": "Resto de Buenos Aires"}
REGIONES = ("GBA", "Pampeana", "Noreste", "Noroeste", "Cuyo", "Patagonia")
ALIAS_REGIONES = {"Gran Buenos Aires": "GBA", "Región GBA": "GBA"}
AGLOMERADOS = (
    "Gran Buenos Aires", "Partidos del GBA", "Gran La Plata", "Bahía Blanca – Cerri", "Gran Rosario", "Gran Santa Fe",
    "Gran Paraná", "Posadas", "Gran Resistencia", "Comodoro Rivadavia – Rada Tilly", "Gran Mendoza", "Corrientes",
    "Gran Córdoba", "Concordia", "Formosa", "Neuquén – Plottier", "Santiago del Estero – La Banda", "Jujuy – Palpalá",
    "Río Gallegos", "Gran Catamarca", "Salta", "La Rioja", "San Luis – El Chorrillo", "Gran San Juan",
    "Gran Tucumán – Tafí Viejo", "Santa Rosa – Toay", "Ushuaia – Río Grande", "Ciudad Autónoma de Buenos Aires",
    "Mar del Plata – Batán", "Río Cuarto", "San Nicolás – Villa Constitución", "Rawson – Trelew",
    "Viedma – Carmen de Patagones", "Total aglomerados del interior", "Partidos del conurbano",
)
ALIAS_AGLOMERADOS = {"24 partidos del Gran Buenos Aires": "Partidos del GBA", "24 partidos del GBA": "Partidos del GBA"}
# Indicadores cuyos datos son de otros países: la geografía es el país (cobertura o nombre).
INDICADORES_DEL_MUNDO = frozenset({
    "Cuenta corriente por país", "Inversión extranjera directa en el mundo", "Brasil",
    "Rendimiento de los bonos del Tesoro de Estados Unidos", "Tasas de interés internacionales",
    "Brotes de inflación alta",
})
GEOGRAFIA_POR_INDICADOR = {
    "Brasil": ("País", "Brasil"),
    "Rendimiento de los bonos del Tesoro de Estados Unidos": ("País", "Estados Unidos"),
    "Brotes de inflación alta": ("Mundo y bloques", "Mundo"),
}
# Indicadores de encuestas por aglomerado: «Corrientes», «Salta» o «Formosa» son aglomerados.
INDICADORES_POR_AGLOMERADO = frozenset({
    "Tasas del mercado de trabajo (EPH)", "Población según condición de actividad (EPH)", "Pobreza e indigencia",
    "Distribución del ingreso",
})
BLOQUES = ("Mundo", "Total de países y regiones", "UE-28", "Unión Europea", "Mercosur", "Zona Euro")


def geografia(nombre: str, indicador: str, cobertura: str, fuente: str) -> tuple[str, str]:
    """(nivel geográfico, geografía) de la serie."""
    if indicador in GEOGRAFIA_POR_INDICADOR:
        return GEOGRAFIA_POR_INDICADOR[indicador]
    if fuente == "fred-cpiaucsl":
        return "País", "Estados Unidos"
    segmentos = [s.strip() for s in re.sub(r"\s*\([^()]*\)\s*$", "", nombre or "").split(" · ")[1:]]
    if indicador in INDICADORES_DEL_MUNDO or fuente == "bm-inflacion":
        for segmento in reversed(segmentos):
            if segmento in BLOQUES:
                return "Mundo y bloques", segmento
        if fuente == "bm-inflacion" and cobertura:
            return "País", cobertura
        return ("País", segmentos[-1]) if segmentos else ("Mundo y bloques", "Mundo")
    por_aglomerado = indicador in INDICADORES_POR_AGLOMERADO
    for segmento in reversed(segmentos):
        if por_aglomerado and segmento in AGLOMERADOS:
            if segmento == "Gran Buenos Aires":
                return "Región", "GBA"
            return "Aglomerado", segmento
        if segmento in REGIONES or segmento in ALIAS_REGIONES:
            return "Región", ALIAS_REGIONES.get(segmento, segmento)
        if segmento in PROVINCIAS or segmento in ALIAS_PROVINCIAS:
            return "Provincia", ALIAS_PROVINCIAS.get(segmento, segmento)
        if segmento in AGLOMERADOS or segmento in ALIAS_AGLOMERADOS:
            return "Aglomerado", ALIAS_AGLOMERADOS.get(segmento, segmento)
    if cobertura in REGIONES:
        return "Región", cobertura
    return "Total país", "Argentina"
