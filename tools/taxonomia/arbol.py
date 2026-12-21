"""Árbol de temas: Tema > Subtema > Indicador (``docs/taxonomia.md``).

Los doce temas y sus subtemas siguen el documento metodológico «Organización de la base
de datos del Área Macro» (IIEP, v1.0, nov-2026). El indicador es nuestra ``Área``. Cada
decisión es una fila de una tabla: para cambiar dónde va un indicador se cambia su fila.

- ``SUBTEMAS``: por tema, sus subtemas en orden. Los previstos (sin series todavía) se
  declaran en ``PREVISTOS`` y no se muestran en la web mientras no tengan series.
- ``UBICACION``: indicador (``Área``) -> (tema, subtema).
- ``EXCEPCIONES``: (indicador, campo, valor) -> (tema, subtema), para los indicadores
  cuyas partes van a otro tema o subtema. Se mira en orden; la primera que coincide manda.

Un indicador sin fila no corta la corrida: queda en el tema que le dio su módulo, con
subtema «Sin clasificar», y la revisión lo informa.
"""

from __future__ import annotations

import hashlib
import json

SIN_CLASIFICAR = "Sin clasificar"

TEMAS = (
    "Actividad y producto",
    "Precios",
    "Trabajo e ingresos",
    "Indicadores empresariales",
    "Sociedad y demografía",
    "Sector externo",
    "Dinero y bancos",
    "Finanzas públicas",
    "Deuda y endeudamiento",
    "Mercados financieros",
    "Ciclo económico",
    "Economía internacional",
)

# Los nombres de los ocho temas anteriores (hasta el 12/12/2026).
TEMAS_ANTERIORES = {
    "Actividad": "Actividad y producto",
    "Moneda y sistema financiero": "Dinero y bancos",
}

SUBTEMAS = {
    "Actividad y producto": (
        "PIB y oferta y demanda globales", "Producto por rama de actividad", "Ingreso nacional y ahorro",
        "Actividad mensual", "Industria", "Construcción", "Agro, pesca y energía", "Comercio y servicios",
    ),
    "Precios": (
        "Precios al consumidor", "Precios mayoristas y del productor", "Precios implícitos del PIB",
        "Precios internacionales de productos básicos", "Expectativas de inflación",
    ),
    "Trabajo e ingresos": ("Mercado de trabajo", "Empleo registrado", "Salarios", "Distribución del ingreso"),
    "Indicadores empresariales": (
        "Márgenes empresariales", "Rentabilidad y costos por sector", "Balances y demografía de empresas",
    ),
    "Sociedad y demografía": ("Pobreza e indigencia", "Población", "Condiciones de vida"),
    "Sector externo": (
        "Balance de pagos", "Posición de inversión internacional", "Inversión extranjera directa",
        "Reservas internacionales", "Comercio exterior: totales e índices", "Exportaciones", "Importaciones",
        "Balance cambiario y mercado de cambios", "Tipo de cambio nominal", "Tipo de cambio real y competitividad",
        "Turismo internacional",
    ),
    "Dinero y bancos": (
        "Base monetaria", "Agregados monetarios y depósitos", "Préstamos y crédito", "Tasas de interés",
        "Balance del BCRA", "Entidades financieras", "Indexación", "Medios de pago",
    ),
    "Finanzas públicas": (
        "Recaudación tributaria", "Cuenta ahorro-inversión-financiamiento", "Gasto público consolidado",
        "Seguridad social y política de ingresos",
    ),
    "Deuda y endeudamiento": ("Deuda externa", "Endeudamiento del sector privado", "Deuda pública nacional y provincial"),
    "Mercados financieros": ("Renta variable", "Renta fija y riesgo país", "Fondos comunes de inversión", "Futuros de dólar"),
    "Ciclo económico": (
        "Confianza y expectativas", "Índices de difusión", "Indicadores compuestos", "Cronología", "Producto potencial",
    ),
    "Economía internacional": (
        "Brasil", "Estados Unidos y tasas internacionales", "Comparaciones internacionales", "Commodities",
        "Tipos de cambio de socios",
    ),
}

# Subtemas previstos: existen en el árbol, todavía sin series.
PREVISTOS = frozenset({
    ("Indicadores empresariales", "Márgenes empresariales"),
    ("Indicadores empresariales", "Rentabilidad y costos por sector"),
    ("Indicadores empresariales", "Balances y demografía de empresas"),
    ("Sociedad y demografía", "Población"),
    ("Sociedad y demografía", "Condiciones de vida"),
    ("Dinero y bancos", "Medios de pago"),
    ("Deuda y endeudamiento", "Deuda pública nacional y provincial"),
    ("Ciclo económico", "Producto potencial"),
    ("Economía internacional", "Commodities"),
    ("Economía internacional", "Tipos de cambio de socios"),
})

_A, _P, _T, _S = "Actividad y producto", "Precios", "Trabajo e ingresos", "Sociedad y demografía"
_X, _D, _F, _E = "Sector externo", "Dinero y bancos", "Finanzas públicas", "Deuda y endeudamiento"
_M, _C, _I = "Mercados financieros", "Ciclo económico", "Economía internacional"

UBICACION = {
    # Actividad y producto
    "PIB": (_A, "PIB y oferta y demanda globales"),
    "Ingreso nacional y ahorro": (_A, "Ingreso nacional y ahorro"),
    "EMAE": (_A, "Actividad mensual"),
    "Actividad Provincial": (_A, "Actividad mensual"),
    "IPI manufacturero": (_A, "Industria"),
    "Encuesta industrial": (_A, "Industria"),
    "Industria automotriz": (_A, "Industria"),
    "Industria siderúrgica": (_A, "Industria"),
    "Producción industrial por producto": (_A, "Industria"),
    "Utilización de la capacidad instalada": (_A, "Industria"),
    "Ventas al mercado interno": (_A, "Industria"),
    "ISAC": (_A, "Construcción"),
    "Biocombustibles": (_A, "Agro, pesca y energía"),
    "Captura pesquera": (_A, "Agro, pesca y energía"),
    "Electricidad": (_A, "Agro, pesca y energía"),
    "Faena pecuaria": (_A, "Agro, pesca y energía"),
    "Gas natural": (_A, "Agro, pesca y energía"),
    "Hidrocarburos por empresa": (_A, "Agro, pesca y energía"),
    "Petróleo y derivados": (_A, "Agro, pesca y energía"),
    "Pozos y metros perforados": (_A, "Agro, pesca y energía"),
    "Producción agrícola": (_A, "Agro, pesca y energía"),
    "Ocupación hotelera": (_A, "Comercio y servicios"),
    "Patentamientos de automotores": (_A, "Comercio y servicios"),
    "Transferencias de automotores usados": (_A, "Comercio y servicios"),
    "Servicios públicos": (_A, "Comercio y servicios"),
    "Ventas en autoservicios mayoristas": (_A, "Comercio y servicios"),
    "Ventas en centros de compras": (_A, "Comercio y servicios"),
    "Ventas en supermercados": (_A, "Comercio y servicios"),
    # Precios
    "IPC": (_P, "Precios al consumidor"),
    "Precios de cigarrillos": (_P, "Precios al consumidor"),
    "Precios mayoristas": (_P, "Precios mayoristas y del productor"),
    "ICC": (_P, "Precios mayoristas y del productor"),
    "Índice de precios combinado": (_P, "Precios mayoristas y del productor"),
    "Precios implícitos del PIB": (_P, "Precios implícitos del PIB"),
    "Precios internacionales de productos básicos": (_P, "Precios internacionales de productos básicos"),
    "IPMP": (_P, "Precios internacionales de productos básicos"),
    "Expectativas": (_P, "Expectativas de inflación"),
    # Trabajo e ingresos
    "Tasas del mercado de trabajo (EPH)": (_T, "Mercado de trabajo"),
    "Población según condición de actividad (EPH)": (_T, "Mercado de trabajo"),
    "Empleo registrado (SIPA)": (_T, "Empleo registrado"),
    "Empleo (EIL)": (_T, "Empleo registrado"),
    "Puestos de trabajo registrados": (_T, "Empleo registrado"),
    "Obreros ocupados y horas trabajadas en la industria": (_T, "Empleo registrado"),
    "Índice de salarios": (_T, "Salarios"),
    "RIPTE": (_T, "Salarios"),
    "Remuneraciones del empleo registrado": (_T, "Salarios"),
    "Salario mínimo y haberes": (_T, "Salarios"),
    "Salarios industriales": (_T, "Salarios"),
    "Distribución del ingreso": (_T, "Distribución del ingreso"),
    "Cuenta de generación del ingreso": (_T, "Distribución del ingreso"),
    # Sociedad y demografía
    "Pobreza e indigencia": (_S, "Pobreza e indigencia"),
    "Canastas básicas": (_S, "Pobreza e indigencia"),
    # Sector externo
    "Balanza de pagos": (_X, "Balance de pagos"),
    "Posición de inversión internacional": (_X, "Posición de inversión internacional"),
    "Inversión extranjera directa (BCRA)": (_X, "Inversión extranjera directa"),
    "Reservas internacionales": (_X, "Reservas internacionales"),
    "Intercambio comercial argentino": (_X, "Comercio exterior: totales e índices"),
    "Índices de precios y cantidades del comercio exterior": (_X, "Comercio exterior: totales e índices"),
    "Complejos exportadores de oleaginosas y cereales": (_X, "Exportaciones"),
    "Empresas exportadoras": (_X, "Exportaciones"),
    "Índices de difusión de las exportaciones": (_X, "Exportaciones"),
    "Precios FOB oficiales": (_X, "Exportaciones"),
    "Balance cambiario": (_X, "Balance cambiario y mercado de cambios"),
    "Mercado de cambios": (_X, "Balance cambiario y mercado de cambios"),
    "Volumen operado en el mercado de cambios": (_X, "Balance cambiario y mercado de cambios"),
    "Restricción a la compra de dólares": (_X, "Balance cambiario y mercado de cambios"),
    "Tipo de cambio nominal": (_X, "Tipo de cambio nominal"),
    "Tipo de cambio real": (_X, "Tipo de cambio real y competitividad"),
    "Turismo internacional": (_X, "Turismo internacional"),
    # Dinero y bancos
    "Base monetaria": (_D, "Base monetaria"),
    "Agregados monetarios": (_D, "Agregados monetarios y depósitos"),
    "Depósitos": (_D, "Agregados monetarios y depósitos"),
    "Tasas y montos de depósitos": (_D, "Agregados monetarios y depósitos"),
    "Préstamos": (_D, "Préstamos y crédito"),
    "Tasas de interés": (_D, "Tasas de interés"),
    "Mercado de call y pases": (_D, "Tasas de interés"),
    "Balance del BCRA": (_D, "Balance del BCRA"),
    "Instrumentos del BCRA": (_D, "Balance del BCRA"),
    "Encajes": (_D, "Balance del BCRA"),
    "Indicadores del sistema financiero": (_D, "Entidades financieras"),
    "Rentabilidad del sistema financiero": (_D, "Entidades financieras"),
    "Situación patrimonial del sistema financiero": (_D, "Entidades financieras"),
    "Coeficientes de actualización": (_D, "Indexación"),
    # Finanzas públicas
    "Recaudación tributaria": (_F, "Recaudación tributaria"),
    "Transferencias automáticas a provincias": (_F, "Recaudación tributaria"),
    "Cuenta ahorro-inversión-financiamiento (base caja)": (_F, "Cuenta ahorro-inversión-financiamiento"),
    "Cuenta ahorro-inversión-financiamiento (base devengado)": (_F, "Cuenta ahorro-inversión-financiamiento"),
    "Informe mensual de ingresos y gastos (IMIG)": (_F, "Cuenta ahorro-inversión-financiamiento"),
    "Gasto público consolidado": (_F, "Gasto público consolidado"),
    "Gasto en política de ingresos": (_F, "Seguridad social y política de ingresos"),
    "Prestaciones de la seguridad social": (_F, "Seguridad social y política de ingresos"),
    "Asignación Universal por Hijo": (_F, "Seguridad social y política de ingresos"),
    # Deuda y endeudamiento
    "Deuda externa": (_E, "Deuda externa"),
    "Financiamiento en el mercado de capitales": (_E, "Endeudamiento del sector privado"),
    # Mercados financieros
    "Índices bursátiles": (_M, "Renta variable"),
    "Riesgo país": (_M, "Renta fija y riesgo país"),
    "Títulos públicos": (_M, "Renta fija y riesgo país"),
    "Fondos comunes de inversión": (_M, "Fondos comunes de inversión"),
    "Dólar futuro": (_M, "Futuros de dólar"),
    # Ciclo económico
    "Confianza del consumidor": (_C, "Confianza y expectativas"),
    "Confianza en el gobierno": (_C, "Confianza y expectativas"),
    "Incertidumbre multidimensional": (_C, "Indicadores compuestos"),
    "ICA-ARG": (_C, "Indicadores compuestos"),
    "ILA-ARG": (_C, "Indicadores compuestos"),
    "Índice de difusión del ciclo": (_C, "Índices de difusión"),
    "Cronología del ciclo económico": (_C, "Cronología"),
    # Economía internacional
    "Brasil": (_I, "Brasil"),
    "Rendimiento de los bonos del Tesoro de Estados Unidos": (_I, "Estados Unidos y tasas internacionales"),
    "Tasas de interés internacionales": (_I, "Estados Unidos y tasas internacionales"),
    "Cuenta corriente por país": (_I, "Comparaciones internacionales"),
    "Inversión extranjera directa en el mundo": (_I, "Comparaciones internacionales"),
    "Brotes de inflación alta": (_I, "Comparaciones internacionales"),
}

# (indicador, campo de la serie, valor) -> (tema, subtema). Campos: «cobertura» (Subárea 1),
# «apertura» (Subárea 2) y «fuente» (Código fuente).
EXCEPCIONES = (
    ("PIB", "cobertura", "Valor agregado bruto por rama", (_A, "Producto por rama de actividad")),
    ("PIB", "cobertura", "Valor bruto de producción por rama", (_A, "Producto por rama de actividad")),
    ("PIB", "cobertura", "Por sector de actividad", (_A, "Producto por rama de actividad")),
    ("ISAC", "cobertura", "Puestos de trabajo", (_T, "Empleo registrado")),
    ("Intercambio comercial argentino", "cobertura", "Exportaciones", (_X, "Exportaciones")),
    ("Intercambio comercial argentino", "cobertura", "Importaciones", (_X, "Importaciones")),
    ("IPC", "fuente", "fred-cpiaucsl", (_I, "Estados Unidos y tasas internacionales")),
    ("IPC", "fuente", "bm-inflacion", (_I, "Comparaciones internacionales")),
    # REM: la inflación esperada va a Precios; el resto de sus variables, a Ciclo.
    ("Expectativas", "apertura", "IPC", (_P, "Expectativas de inflación")),
    ("Expectativas", "apertura", "IPC núcleo", (_P, "Expectativas de inflación")),
    ("Expectativas", "cobertura", "REM", (_C, "Confianza y expectativas")),
)

_CAMPOS = {"cobertura": 0, "apertura": 1, "fuente": 2}


def ubicar(indicador: str, cobertura: str = "", apertura: str = "", fuente: str = "") -> tuple[str, str] | None:
    """Tema y subtema de un indicador; None si el indicador no tiene fila en el árbol."""
    valores = (cobertura, apertura, fuente)
    for nombre, campo, valor, destino in EXCEPCIONES:
        if nombre == indicador and valores[_CAMPOS[campo]] == valor:
            return destino
    return UBICACION.get(indicador)


def tema_actual(tema: str) -> str:
    """El nombre vigente de un tema (acepta los ocho nombres anteriores)."""
    return TEMAS_ANTERIORES.get(tema, tema)


def huella() -> str:
    """Huella del árbol: la v1 y la v2 tienen que dar la misma (tests/test_arbol.py)."""
    contenido = {
        "temas": TEMAS, "subtemas": SUBTEMAS, "previstos": sorted(PREVISTOS),
        "ubicacion": sorted(UBICACION.items()), "excepciones": EXCEPCIONES,
    }
    return hashlib.sha256(json.dumps(contenido, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
