"""Corrige dos deflactores del libro de coyuntura que pidió Joaquín Waldman (IIEP), el 18/12/2026.

* **Salarios, columnas AA a AH (índices reales).** El salario de un mes se deflacta con el IPC del mes
  siguiente: el divisor pasa de ``IPC!B<fila>`` a ``IPC!B<fila + 1>`` (septiembre de 2026: ``/IPC!B1008``
  en vez de ``/IPC!B1007``) y la base, de ``IPC!$B$888`` a ``IPC!$B$889``.
* **Fiscal, columna K (gasto real).** Toda la columna multiplica por ``IPC!$F$990``; las filas de julio
  y agosto de 2025 multiplicaban por ``IPC!$F$993``.

El actualizador copia hacia abajo la fórmula vigente con referencias relativas, así que los meses
nuevos heredan la corrección: no hay un generador que tocar. Si la fórmula de un mes nuevo usa un IPC
que todavía no salió, el actualizador la deja para cuando llegue («fórmulas en espera»).

Es idempotente: una fórmula ya corregida no vuelve a cambiar. Abre el libro con el motor del
actualizador (LibreOffice en Linux, Excel en Windows), recalcula y guarda.

Uso: ``python -m coyuntura.herramientas.corregir_deflactores [--origen ruta] [--simular]``
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from openpyxl import load_workbook
from openpyxl.utils import get_column_letter

SALARIOS = "Salarios"
COLUMNAS_SALARIOS = ("AA", "AB", "AC", "AD", "AE", "AF", "AG", "AH")
BASE_VIEJA, BASE_NUEVA = "IPC!$B$888", "IPC!$B$889"
_DIVISOR = re.compile(r"IPC!(\$?)B(\d+)(?![\d])")   # B con fila relativa (sin $ delante del número)

FISCAL = "Fiscal"
COLUMNA_FISCAL = "K"
GASTO_VIEJO, GASTO_NUEVO = "IPC!$F$993", "IPC!$F$990"


def corregir_salarios(formula: str) -> str:
    """El divisor del mismo mes pasa al mes siguiente y la base, de $B$888 a $B$889."""
    if not (isinstance(formula, str) and formula.startswith("=") and BASE_VIEJA in formula):
        return formula
    nueva = formula.replace(BASE_VIEJA, BASE_NUEVA)
    return _DIVISOR.sub(lambda m: f"IPC!{m[1]}B{int(m[2]) + 1}", nueva)


def corregir_fiscal(formula: str) -> str:
    if not (isinstance(formula, str) and formula.startswith("=")):
        return formula
    return formula.replace(GASTO_VIEJO, GASTO_NUEVO)


def cambios(ruta: Path) -> list[tuple[str, str, str, str]]:
    """(hoja, celda, antes, después) de cada fórmula que hay que corregir."""
    libro = load_workbook(ruta, read_only=True)
    salida = []
    try:
        for hoja, columnas, corregir in ((SALARIOS, COLUMNAS_SALARIOS, corregir_salarios),
                                         (FISCAL, (COLUMNA_FISCAL,), corregir_fiscal)):
            ws = libro[hoja]
            indices = {get_column_letter(i): i for i in range(1, ws.max_column + 1)}
            primera, ultima = min(indices[c] for c in columnas), max(indices[c] for c in columnas)
            for fila, valores in enumerate(ws.iter_rows(min_col=primera, max_col=ultima, values_only=True), start=1):
                for desplazamiento, valor in enumerate(valores):
                    columna = get_column_letter(primera + desplazamiento)
                    if columna in columnas:
                        nueva = corregir(valor)
                        if nueva != valor:
                            salida.append((hoja, f"{columna}{fila}", valor, nueva))
    finally:
        libro.close()
    return salida


def aplicar(ruta: Path, lista: list[tuple[str, str, str, str]]) -> None:
    from coyuntura.actualizador.motor import Excel
    with Excel() as excel:
        excel.abrir(ruta)
        for hoja, celda, _, nueva in lista:
            excel.escribir_formula(excel.hoja(hoja), celda, nueva)
        excel.recalcular()
        excel.guardar()


def main(argv: list[str] | None = None) -> int:
    from coyuntura.actualizador import config
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--origen", type=Path, default=config.ARCHIVO)
    parser.add_argument("--simular", action="store_true", help="sólo muestra lo que cambiaría")
    args = parser.parse_args(argv)
    lista = cambios(args.origen)
    if not lista:
        print("No hay deflactores por corregir")
        return 0
    for hoja, celda, antes, despues in lista[:6] + lista[-4:]:
        print(f"{hoja}!{celda}: {antes}  ->  {despues}")
    print(f"{len(lista)} fórmulas: {sum(h == SALARIOS for h, *_ in lista)} en {SALARIOS}, "
          f"{sum(h == FISCAL for h, *_ in lista)} en {FISCAL}")
    if not args.simular:
        aplicar(args.origen, lista)
        print("Libro corregido, recalculado y guardado")
    return 0


if __name__ == "__main__":
    sys.exit(main())
