"""Índice de restricción a la compra de dólares para atesoramiento de personas humanas (IIEP).

Mira, Montes Rojas, Fernández y Toledo, «Dollars Left Untouched» (LXI Reunión Anual de la AAEP,
2026), anexo «Household Dollar-Purchase Restriction Index». Por mes, con las reglas vigentes el
último día:

    R = 100 − (100 − A) / (1 + T/100)

* ``A`` (0–100): puntaje ordinal de las reglas de acceso del BCRA para la compra ordinaria de
  dólares para atesoramiento de una persona humana residente (100 = compra suspendida).
* ``T`` (%): recargo pagado al comprar, impuesto PAIS más percepciones, sobre el tipo de cambio
  oficial; con la compra suspendida no se informa y R = 100.

No baja nada: los eventos (norma, vigencia y puntaje o alícuotas) están en
``scrapers/eventos/restriccion_cambiaria.json``, versionado, y se editan cuando cambia una regla.
La serie llega hasta el último mes que termina antes o en ``revisado_hasta``. Publica las tres
series y la hoja de eventos que muestra SeriesMacro.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from scrapers.scraper_IED import SOLO_FECHAS_DE_LA_FUENTE, guardar_datos_preservando_formato
from tools.generar_codificacion import generar

ROOT = Path(__file__).resolve().parents[1]
ARCHIVO_BD = ROOT / "BD.xlsx"
EVENTOS = Path(__file__).resolve().parent / "eventos" / "restriccion_cambiaria.json"
CODIGO = "iiep-restriccion"
HOJA = "IIEP Restriccion cambiaria M"
HOJA_EVENTOS = "IIEP Restriccion eventos"
INICIO = pd.Timestamp("2006-01-01")
AUTORES = "Pablo J. Mira, Gabriel Montes Rojas, Hermes Fernández y Fernando Toledo"
DOCUMENTO = (
    "Mira, P. J., Montes Rojas, G., Fernández, H. y Toledo, F. (2026). «Dollars Left Untouched: Dollar-Purchase "
    "Restrictions, Real Appreciation, and Consumption Smoothing in Argentina». Documento de trabajo presentado en la "
    "LXI Reunión Anual de la Asociación Argentina de Economía Política (AAEP), Facultad de Ciencias Económicas, "
    "Universidad Nacional de Tucumán, 18 al 20 de noviembre de 2026."
)
COLUMNAS = {
    "r": "Índice de restricción (R)",
    "a": "Puntaje de acceso (A)",
    "t": "Recargo impositivo (T)",
}


def leer_eventos(ruta: Path = EVENTOS) -> dict:
    eventos = json.loads(ruta.read_text(encoding="utf-8"))
    for tipo in ("acceso", "impuestos"):
        fechas = [pd.Timestamp(e["vigencia"]) for e in eventos[tipo]]
        if fechas != sorted(fechas) or len(set(fechas)) != len(fechas):
            raise ValueError(f"Los eventos de {tipo} deben estar en orden de vigencia y sin fechas repetidas")
        if fechas[0] > INICIO:
            raise ValueError(f"Los eventos de {tipo} tienen que empezar a regir el {INICIO:%Y-%m-%d} o antes")
    for evento in eventos["acceso"]:
        if not 0 <= evento["A"] <= 100:
            raise ValueError(f"Puntaje de acceso fuera de 0–100: {evento}")
    for evento in eventos["impuestos"]:
        if evento["PAIS"] < 0 or evento["percepcion"] < 0:
            raise ValueError(f"Alícuota negativa: {evento}")
    provisorio = eventos.get("provisorio")
    if provisorio and pd.Timestamp(provisorio["desde"]) > pd.Timestamp(eventos["revisado_hasta"]):
        raise ValueError("provisorio.desde no puede ser posterior a revisado_hasta")
    return eventos


def _vigente(eventos: list[dict], dia: pd.Timestamp) -> dict:
    return [e for e in eventos if pd.Timestamp(e["vigencia"]) <= dia][-1]


def indice(acceso: float, recargo: float) -> float:
    """R para un puntaje de acceso y un recargo en %; con la compra suspendida (A = 100), 100."""
    return 100.0 if acceso >= 100 else 100 - (100 - acceso) / (1 + recargo / 100)


def calcular(eventos: dict) -> pd.DataFrame:
    """Una fila por mes, con las reglas vigentes el último día del mes."""
    hasta = pd.Timestamp(eventos["revisado_hasta"])
    ultimo = (hasta + pd.offsets.MonthEnd(0)).normalize()
    if ultimo != hasta.normalize():
        ultimo = (hasta - pd.offsets.MonthEnd(1)).normalize()
    filas = []
    for mes in pd.date_range(INICIO, ultimo, freq="MS"):
        fin = mes + pd.offsets.MonthEnd(0)
        acceso = _vigente(eventos["acceso"], fin)["A"]
        impuesto = _vigente(eventos["impuestos"], fin)
        recargo = impuesto["PAIS"] + impuesto["percepcion"]
        filas.append({
            "fecha": mes,
            COLUMNAS["r"]: round(indice(acceso, recargo), 6),
            COLUMNAS["a"]: float(acceso),
            COLUMNAS["t"]: None if acceso >= 100 else float(recargo),
        })
    return pd.DataFrame(filas)


def tabla_eventos(eventos: dict) -> pd.DataFrame:
    """Una fila por fecha de vigencia con el cambio de acceso, el impositivo o los dos."""
    filas: dict[pd.Timestamp, dict] = {}
    for evento in eventos["acceso"]:
        filas.setdefault(pd.Timestamp(evento["vigencia"]), {}).update(
            {"Norma BCRA": f"Comunicación {evento['norma']}", "Puntaje de acceso (A)": evento["A"],
             "Regla de acceso": evento["regla"]})
    for evento in eventos["impuestos"]:
        filas.setdefault(pd.Timestamp(evento["vigencia"]), {}).update(
            {"Impuesto PAIS (%)": evento["PAIS"], "Percepción (%)": evento["percepcion"],
             "Recargo impositivo (T)": evento["PAIS"] + evento["percepcion"], "Cambio impositivo": evento["cambio"]})
    columnas = ["Norma BCRA", "Puntaje de acceso (A)", "Regla de acceso", "Impuesto PAIS (%)", "Percepción (%)",
                "Recargo impositivo (T)", "Cambio impositivo"]
    datos = pd.DataFrame([{"fecha": fecha, **valores} for fecha, valores in sorted(filas.items())])
    return datos.reindex(columns=["fecha", *columnas])


def filas_indice(serie: pd.DataFrame, provisorio: dict | None = None) -> pd.DataFrame:
    comun = (
        " Por mes, con las reglas vigentes el último día. Cálculo propio a partir de las Comunicaciones del BCRA y de "
        "las resoluciones de AFIP/ARCA, con el criterio de los autores."
    )
    if provisorio:
        desde = pd.Timestamp(provisorio["desde"])
        comun += f" Desde {desde:%m/%Y} los valores son provisorios: {provisorio['motivo']}"
    definiciones = {
        "r": ("restriccion-r-m", "Índice de restricción a la compra de dólares para atesoramiento",
              "Índice 0–100",
              "Nivel de restricción que enfrenta una persona humana residente para comprar dólares para atesoramiento "
              "en el mercado oficial: R = 100 − (100 − A)/(1 + T/100). Más alto, más restrictivo; 100 con la compra "
              "suspendida. Es una convención para resumir reglas y recargos, no la probabilidad de no poder comprar."),
        "a": ("restriccion-a-m", "Puntaje de acceso a la compra de dólares para atesoramiento", "Puntaje 0–100",
              "Calificación ordinal de las reglas de acceso del BCRA: 0 sin restricciones generales, 5 sin cupo "
              "estrecho pero con requisitos operativos, 25 conformidad previa sobre USD 10.000, 90 cupo de USD 200 o "
              "reapertura comparable, 100 compra suspendida. No es el porcentaje de hogares excluidos."),
        "t": ("restriccion-t-m", "Recargo impositivo sobre la compra de dólares para atesoramiento",
              "% del tipo de cambio oficial",
              "Impuesto PAIS más percepciones pagadas al comprar, aunque después puedan computarse o devolverse. No "
              "incluye la brecha con el paralelo ni comisiones. Sin dato con la compra suspendida."),
    }
    filas = []
    for clave, (id_serie, nombre, unidad, descripcion) in definiciones.items():
        valores = serie[["fecha", COLUMNAS[clave]]].dropna()
        filas.append({
            "ID": id_serie, "Código fuente": CODIGO, "Nombre serie": nombre, "Variable": f"restriccion_{clave}",
            "Unidad": unidad, "Valoración": "No aplica", "Descripción": descripcion + comun, "Frecuencia": "M",
            "Pestaña BD": HOJA, "Columna BD": COLUMNAS[clave], "Archivo origen": EVENTOS.name, "Hoja origen": "eventos",
            "Origen": "Instituto Interdisciplinario de Economía Política (IIEP-UBA-CONICET)", "Fuente": DOCUMENTO,
            "Catálogo ID": "iiep-series-macro", "Dataset ID": "restriccion-compra-dolares",
            "Título dataset": "Restricción a la compra de dólares para atesoramiento", "Tema dataset": "Tipo de cambio",
            "Responsable dataset": f"IIEP-UBA-CONICET ({AUTORES})",
            "Fuente de valores": "Eventos de las Comunicaciones del BCRA y de AFIP/ARCA; cálculo con la fórmula de los autores",
            "Fecha inicio": valores["fecha"].min(), "Fecha fin": valores["fecha"].max(), "Estado": "VIGENTE",
            "Institución": "IIEP", "Área": "Restricciones cambiarias", "Tema": "Sector externo",
        })
    return pd.DataFrame(filas)


def procesar() -> dict[str, object]:
    eventos = leer_eventos()
    serie = calcular(eventos)
    tabla = tabla_eventos(eventos)
    serie.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    tabla.attrs[SOLO_FECHAS_DE_LA_FUENTE] = True
    guardar_datos_preservando_formato(ARCHIVO_BD, {HOJA: serie, HOJA_EVENTOS: tabla}, {HOJA: "M", HOJA_EVENTOS: "D"},
                                      {HOJA, HOJA_EVENTOS})
    generar(filas_indice(serie, eventos.get("provisorio")))
    resumen = {"meses": len(serie), "eventos": len(tabla), "hasta": serie["fecha"].max(),
               "ultimo_R": serie[COLUMNAS["r"]].iloc[-1]}
    print(f"IIEP restricción cambiaria terminado: {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar()


if __name__ == "__main__":
    ejecutar()
