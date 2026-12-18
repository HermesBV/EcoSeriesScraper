"""Pruebas de la corrección de deflactores del libro de coyuntura (sin LibreOffice)."""

import tempfile
import unittest
from pathlib import Path

from openpyxl import Workbook

from coyuntura.herramientas import corregir_deflactores as c


class FormulasTests(unittest.TestCase):
    def test_salarios_ipc_del_mes_siguiente_y_base_desfasada(self) -> None:
        # Las dos formas que tiene el libro (AA:AC con base fija; AD:AH sin ella), con las fórmulas reales.
        self.assertEqual(c.corregir_salarios("=+B389/IPC!B1007*IPC!$B$888/$B$270*100"),
                         "=+B389/IPC!B1008*IPC!$B$889/$B$270*100")
        self.assertEqual(c.corregir_salarios("=+E389/IPC!$B1007*IPC!$B$888"), "=+E389/IPC!$B1008*IPC!$B$889")
        self.assertEqual(c.corregir_salarios("=+C270/IPC!$B888*IPC!$B$888/$C$270*100"),
                         "=+C270/IPC!$B889*IPC!$B$889/$C$270*100")

    def test_salarios_es_idempotente_y_no_toca_otras_formulas(self) -> None:
        corregida = c.corregir_salarios("=+B389/IPC!B1007*IPC!$B$888/$B$270*100")
        self.assertEqual(c.corregir_salarios(corregida), corregida)
        self.assertEqual(c.corregir_salarios("=+AD370/AD354-1"), "=+AD370/AD354-1")
        self.assertEqual(c.corregir_salarios(78.3), 78.3)

    def test_fiscal_todo_el_gasto_real_a_precios_de_la_fila_990(self) -> None:
        self.assertEqual(c.corregir_fiscal("=+D68/IPC!F993*IPC!$F$993"), "=+D68/IPC!F993*IPC!$F$990")
        self.assertEqual(c.corregir_fiscal("=+D67/IPC!F992*IPC!$F$990"), "=+D67/IPC!F992*IPC!$F$990")


class CambiosTests(unittest.TestCase):
    def test_lista_solo_las_columnas_pedidas(self) -> None:
        wb = Workbook()
        salarios = wb.active
        salarios.title = "Salarios"
        salarios["B389"] = 1.0
        salarios["AA389"] = "=+B389/IPC!B1007*IPC!$B$888/$B$270*100"
        salarios["AJ389"] = "=+AA389/AA377-1"   # interanual real: no se toca
        fiscal = wb.create_sheet("Fiscal")
        fiscal["K68"] = "=+D68/IPC!F993*IPC!$F$993"
        fiscal["L68"] = "=+I68/IPC!F993*IPC!$F$993"   # recaudación real: no se toca
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / "libro.xlsx"
            wb.save(ruta)
            lista = c.cambios(ruta)
        self.assertEqual([(h, celda) for h, celda, _, _ in lista], [("Salarios", "AA389"), ("Fiscal", "K68")])


if __name__ == "__main__":
    unittest.main()
