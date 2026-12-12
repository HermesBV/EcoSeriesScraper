"""Repositorios: la misma serie publicada por más de un canal, y cuál se prefiere.

Dos series son la misma sólo si coinciden sus metadatos (la clave de concepto: indicador,
nombre, frecuencia, transformación, ajuste, base de precios, geografía, tipo de medida, moneda
y escala; no la unidad, que cada canal escribe a su modo) **y** sus
valores en el período común. De cada grupo se prefiere, en este orden, la que está al día,
la del organismo productor (descarga directa del que la produce) y la más larga.

Los tres criterios, las tolerancias y el orden son constantes de este módulo. Lo corre
``main.py`` al final de la corrida (suelto: ``python -m tools.taxonomia.repositorios``),
porque compara valores: un scraper suelto conserva lo calculado en la corrida anterior.
"""

from __future__ import annotations

import math
import sys
import unicodedata
from collections import defaultdict
from collections.abc import Callable, Iterable

import pandas as pd

COLUMNAS = ("Clave de concepto", "Repositorios", "Preferida")
CAMPOS_CLAVE = ("Área", "Nombre serie", "Frecuencia", "Transformación", "Ajuste", "Base de precios",
                "Geografía", "Tipo de medida", "Moneda", "Escala")
# Coincidencia de valores: al menos MINIMO_COMUNES fechas en común y, de ellas, una
# proporción PROPORCION que difiere en menos que la tolerancia (absoluta para el redondeo de
# la publicación y relativa para las cifras grandes). Admite que un canal no haya tomado
# todavía la última revisión de la fuente.
MINIMO_COMUNES = 6
PROPORCION = 0.95
TOLERANCIA_ABSOLUTA = 0.0051
TOLERANCIA_RELATIVA = 1e-4
EXCLUIDA = "EXCLUIDA"

# leer(pestaña, columnas) -> {columna: serie de valores indexada por fecha}
Lector = Callable[[str, list[str]], dict[str, pd.Series]]


def _plano(valor: object) -> str:
    texto = "" if valor is None or (isinstance(valor, float) and math.isnan(valor)) else str(valor)
    texto = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode()
    return " ".join(texto.casefold().split())


def clave(fila: dict) -> str:
    return " | ".join(_plano(fila.get(campo)) for campo in CAMPOS_CLAVE)


def iguales(a: pd.Series, b: pd.Series) -> bool:
    """Los valores coinciden en el período común (ver las tolerancias arriba)."""
    a, b = a.dropna(), b.dropna()
    comunes = a.index.intersection(b.index)
    if len(comunes) < MINIMO_COMUNES:
        return False
    x = pd.to_numeric(a.loc[comunes], errors="coerce").astype(float)
    y = pd.to_numeric(b.loc[comunes], errors="coerce").astype(float)
    diferencia = (x - y).abs()
    tolerancia = (pd.concat([x.abs(), y.abs()], axis=1).max(axis=1) * TOLERANCIA_RELATIVA).clip(lower=TOLERANCIA_ABSOLUTA)
    return bool((diferencia <= tolerancia).mean() >= PROPORCION)


def en_pausa(fila: dict) -> bool:
    """Series que la web no publica (Hacienda, hasta que se reemplace su scraper; el IMIG propio
    sí). Misma regla que ``en_pausa`` del build de la v2 y de la web de la v1: una serie que no
    se ve nunca es la preferida."""
    def texto(campo: str) -> str:
        return _plano(fila.get(campo))
    if texto("Código fuente") == "mecon-imig":
        return False
    return (texto("Código fuente") == "mecon-hacienda-caja"
            or (texto("Catálogo ID") == "sspm" and texto("Dataset ID") == "452")
            or "informe mensual de ingresos y gastos del sector publico nacional no financiero" in texto("Título dataset")
            or "secretaria de hacienda" in texto("Responsable dataset"))


def _en_porcentaje(serie: pd.Series, unidad: object) -> pd.Series:
    """Una proporción (1 = 100 %) se lleva a porcentaje para compararla con la que viene en %."""
    if _plano(unidad).startswith("proporcion (1 = 100"):
        return pd.to_numeric(serie, errors="coerce") * 100
    return serie


def _del_productor(fila: dict) -> bool:
    """Bajada de la publicación del organismo, no de un portal que la republica."""
    return str(fila.get("Canal") or "") == "Descarga directa"


def _orden(fila: dict) -> tuple:
    """Menor = preferida: publicada, al día, del productor, la más larga, y la identidad (estable)."""
    inicio = pd.to_datetime(fila.get("Fecha inicio"), errors="coerce")
    fin = pd.to_datetime(fila.get("Fecha fin"), errors="coerce")
    largo = (fin - inicio).days if pd.notna(inicio) and pd.notna(fin) else -1
    return (en_pausa(fila), fila.get("Al día") != "Sí", not _del_productor(fila), -largo,
            str(fila.get("Código fuente")), str(fila.get("ID")))


def grupos(inventario: pd.DataFrame) -> dict[str, list[int]]:
    """Grupos de series publicadas con la misma clave y de más de un código fuente."""
    por_clave: dict[str, list[int]] = defaultdict(list)
    for posicion, fila in enumerate(inventario.to_dict("records")):
        if str(fila.get("Estado")) != EXCLUIDA:
            por_clave[clave(fila)].append(posicion)
    filas = inventario.to_dict("records")
    return {c: p for c, p in por_clave.items()
            if len(p) > 1 and len({str(filas[i]["Código fuente"]) for i in p}) > 1}


def marcar(inventario: pd.DataFrame, leer: Lector) -> pd.DataFrame:
    """Completa ``Clave de concepto``, ``Repositorios`` y ``Preferida``."""
    resultado = inventario.copy()
    filas = resultado.to_dict("records")
    resultado["Clave de concepto"] = [clave(f) if str(f.get("Estado")) != EXCLUIDA else None for f in filas]
    resultado["Repositorios"] = None
    resultado["Preferida"] = None
    candidatos = grupos(resultado)
    # Los valores de cada serie candidata, leyendo cada pestaña una sola vez.
    por_hoja: dict[str, list[int]] = defaultdict(list)
    for posiciones in candidatos.values():
        for i in posiciones:
            por_hoja[str(filas[i]["Pestaña BD"])].append(i)
    valores: dict[int, pd.Series] = {}
    for hoja, posiciones in por_hoja.items():
        columnas = [str(filas[i]["Columna BD"]) for i in posiciones]
        try:
            leidas = leer(hoja, columnas)
        except Exception as exc:  # una pestaña ilegible no corta la corrida
            print(f"AVISO repositorios: no se pudo leer {hoja}: {exc}", flush=True)
            continue
        for i, columna in zip(posiciones, columnas):
            if columna in leidas:
                valores[i] = _en_porcentaje(leidas[columna], filas[i].get("Unidad"))
    repositorios: dict[int, list[int]] = {}
    for posiciones in candidatos.values():
        for componente in _iguales_entre_si([i for i in posiciones if i in valores], valores):
            if len({str(filas[i]["Código fuente"]) for i in componente}) < 2:
                continue
            preferida = min(componente, key=lambda i: _orden(filas[i]))
            for i in componente:
                repositorios[i] = [j for j in componente if j != i]
                resultado.iat[i, resultado.columns.get_loc("Preferida")] = "Sí" if i == preferida else "No"
    columna = resultado.columns.get_loc("Repositorios")
    for i, otros in repositorios.items():
        resultado.iat[i, columna] = "; ".join(
            f"{filas[j]['Código fuente']}|{filas[j]['ID']}" for j in sorted(otros, key=lambda j: _orden(filas[j])))
    return resultado


def _iguales_entre_si(posiciones: list[int], valores: dict[int, pd.Series]) -> Iterable[list[int]]:
    """Componentes de series que coinciden en valores (unión de pares iguales)."""
    padre = {i: i for i in posiciones}

    def raiz(i: int) -> int:
        while padre[i] != i:
            padre[i] = padre[padre[i]]
            i = padre[i]
        return i

    for n, i in enumerate(posiciones):
        for j in posiciones[n + 1:]:
            if raiz(i) != raiz(j) and iguales(valores[i], valores[j]):
                padre[raiz(j)] = raiz(i)
    componentes: dict[int, list[int]] = defaultdict(list)
    for i in posiciones:
        componentes[raiz(i)].append(i)
    return [c for c in componentes.values() if len(c) > 1]


def lector_sqlite() -> Lector:
    """Lee de la base SQLite (v2)."""
    from tools import almacen

    def leer(hoja: str, columnas: list[str]) -> dict[str, pd.Series]:
        tabla = almacen.leer_hoja(hoja).set_index("fecha")
        return {c: tabla[c] for c in columnas if c in tabla}
    return leer


def lector_xlsx(ruta) -> Lector:
    """Lee de BD.xlsx (v1) en modo de sólo lectura: el libro se abre una sola vez y cada
    pestaña se recorre una vez, hasta la última columna pedida (``marcar`` pide cada una una vez)."""
    from openpyxl import load_workbook
    libro = None

    def leer(hoja: str, columnas: list[str]) -> dict[str, pd.Series]:
        nonlocal libro
        if libro is None:
            libro = load_workbook(ruta, read_only=True, data_only=True)
        filas = libro[hoja].iter_rows(values_only=True)
        encabezado = [str(c) if c is not None else "" for c in next(filas)]
        lugares = {c: encabezado.index(c) for c in columnas if c in encabezado}
        fechas, datos = [], {c: [] for c in lugares}
        for fila in filas:
            fechas.append(fila[0])
            for c, k in lugares.items():
                datos[c].append(fila[k] if k < len(fila) else None)
        indice = pd.to_datetime(pd.Series(fechas), errors="coerce")
        return {c: pd.Series(v, index=indice) for c, v in datos.items()}

    def cerrar() -> None:
        if libro is not None:
            libro.close()
    leer.cerrar = cerrar  # type: ignore[attr-defined]
    return leer


def main() -> int:
    """Recalcula repositorios y preferidas sobre el índice publicado y lo reescribe."""
    try:
        from tools import almacen
    except ImportError:
        almacen = None
    if almacen is not None:
        indice = almacen.leer_indice()
        if indice is None:
            print("Repositorios: la base no tiene índice", flush=True)
            return 1
        nuevo = marcar(indice, lector_sqlite())
        almacen.escribir_indice(nuevo)
    else:
        from tools import generar_codificacion as generador
        if not generador.INDEX_FILE.is_file():
            print("Repositorios: falta IndiceSeries.xlsx", flush=True)
            return 1
        indice = pd.read_excel(generador.INDEX_FILE, sheet_name="Codificacion", dtype=object)
        lector = lector_xlsx(generador.DB_FILE)
        try:
            nuevo = marcar(indice, lector)
        finally:
            lector.cerrar()
        generador.escribir_indice(nuevo[generador.INVENTORY_COLUMNS])
    marcadas = nuevo["Preferida"].isin(["Sí", "No"])
    print(f"Repositorios: {int(marcadas.sum())} series en {int(nuevo['Preferida'].eq('Sí').sum())} grupos; "
          f"{int(nuevo['Preferida'].eq('No').sum())} copias no preferidas", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
