"""Dimensiones de medida, geografía, origen y «al día» (tools/taxonomia)."""

import unittest

import pandas as pd

from tools.generar_codificacion import al_dia
from tools.taxonomia import dimensiones as D
from tools.taxonomia import origen


class MedidaTests(unittest.TestCase):
    def test_variacion_de_un_indice(self):
        m = D.medir("IPC · Nivel general · Cuyo (var. % mensual)", "%", "IPC")
        self.assertEqual((m.transformacion, m.tipo, m.ajuste, m.base_precios), ("Variación mensual", "Índice", "Original", "No aplica"))

    def test_indice_con_base(self):
        m = D.medir("EMAE · Nivel general (desestacionalizado)", "Índice 2004=100", "EMAE")
        self.assertEqual((m.tipo, m.ajuste, m.base_indice, m.escala), ("Índice", "Desestacionalizada", "2004=100", "No aplica"))
        self.assertEqual(D.base_del_indice("Índice base junio 2022 = 100"), "jun-2022=100")
        self.assertEqual(D.base_del_indice("Coeficiente (2-feb-2002=1)"), "2-feb-2002=1")

    def test_monedas_y_escala(self):
        m = D.medir("Exportaciones · Total", "Millones de dólares", "Intercambio comercial argentino")
        self.assertEqual((m.tipo, m.moneda, m.escala, m.base_precios), ("Flujo", "Dólares", "Millones", "Corrientes"))
        self.assertEqual(m.valoracion(), "Precios corrientes")
        m = D.medir("Tipo de cambio · Oficial", "Pesos por US$", "Tipo de cambio nominal")
        self.assertEqual((m.tipo, m.moneda, m.escala), ("Precio", "Moneda nacional", "No aplica"))
        m = D.medir("Depósitos · Total", "Millones de pesos", "Depósitos")
        self.assertEqual(m.tipo, "Saldo")

    def test_precios_constantes(self):
        m = D.medir("PIB · Total (precios constantes)", "Millones de pesos", "PIB")
        self.assertEqual((m.base_precios, m.valoracion()), ("Constantes", "Precios constantes"))
        self.assertEqual(D.medir("PIB · Total", "Millones de pesos de 2004", "PIB").base_precios, "Constantes")
        m = D.medir("PIB · Total", "Millones de pesos", "PIB", "Oferta y demanda globales a precios de 2004")
        self.assertEqual(m.base_precios, "Constantes")
        self.assertEqual(D.medir("PIB · Total (precios constantes, var. % interanual)", "%", "PIB").base_precios, "Constantes")

    def test_tasas_y_participaciones(self):
        self.assertEqual(D.medir("Tasa de desocupación", "%", "Tasas del mercado de trabajo (EPH)").tipo, "Tasa")
        self.assertEqual(D.medir("Gasto · Total (% del PIB)", "%", "Gasto público consolidado").tipo, "Porcentaje del PIB")
        self.assertEqual(D.medir("Depósitos · Privados (% del total)", "%", "Depósitos").tipo, "Participación")

    def test_sin_unidad_queda_sin_clasificar(self):
        m = D.medir("Algo", "", "Indicador")
        self.assertEqual((m.tipo, m.moneda, m.escala), ("Sin clasificar", "Sin clasificar", "Sin clasificar"))
        self.assertEqual(m.valoracion(), "No aplica")


class GeografiaTests(unittest.TestCase):
    def test_niveles(self):
        g = D.geografia
        self.assertEqual(g("IPC · Nivel general · Cuyo", "IPC", "Cuyo", "indec-ipc"), ("Región", "Cuyo"))
        self.assertEqual(g("Actividad Provincial · CABA", "Actividad Provincial", "", "x"),
                         ("Provincia", "Ciudad Autónoma de Buenos Aires"))
        self.assertEqual(g("Tasa de actividad · Corrientes", "Tasas del mercado de trabajo (EPH)", "Aglomerados", "x"),
                         ("Aglomerado", "Corrientes"))
        self.assertEqual(g("Exportaciones · China", "Intercambio comercial argentino", "Exportaciones", "x"),
                         ("Total país", "Argentina"))
        self.assertEqual(g("Saldo de la cuenta corriente · Albania", "Cuenta corriente por país", "Europa", "x"),
                         ("País", "Albania"))
        self.assertEqual(g("IPC · Nivel general · Bolivia (var. % del promedio anual)", "IPC", "Bolivia", "bm-inflacion"),
                         ("País", "Bolivia"))


class OrigenTests(unittest.TestCase):
    def test_productor_desde_origen(self):
        self.assertEqual(origen.productor("Instituto Nacional de Estadística y Censos (INDEC)", "MECON"), "INDEC")
        self.assertEqual(origen.productor("Secretaría de Energía, Ministerio de Economía", "INDEC"), "Ministerio de Economía")
        self.assertEqual(origen.productor("", "BCRA"), "BCRA")
        self.assertEqual(origen.productor("Organismo nuevo", "X"), "Organismo nuevo")
        self.assertFalse(origen.conocido("Organismo nuevo"))
        self.assertEqual(origen.canal("datos.gob.ar"), "datos.gob.ar")
        self.assertEqual(origen.canal("indec-ipc"), "Descarga directa")


class AlDiaTests(unittest.TestCase):
    def test_rezago_por_frecuencia_y_fuente(self):
        hoy = pd.Timestamp("2026-12-12")
        inventario = pd.DataFrame({
            "Código fuente": ["a", "a", "mch-sipa", "a", "a"],
            "Frecuencia": ["M", "M", "M", "D", "A"],
            "Fecha fin": ["2026-10-01", "2026-09-01", "2026-08-01", None, "2025-01-01"],
        })
        self.assertEqual(al_dia(inventario, hoy, {}), ["Sí", "No", "Sí", "No", "Sí"])

    def test_con_calendario_vale_el_ultimo_periodo_publicado(self):
        hoy = pd.Timestamp("2026-12-12")
        inventario = pd.DataFrame({"Código fuente": ["indec-emae", "indec-emae"], "Frecuencia": ["M", "M"],
                                   "Fecha fin": ["2026-09-01", "2026-08-01"]})
        publicados = {("indec-emae", "M"): pd.Timestamp("2026-09-01")}
        self.assertEqual(al_dia(inventario, hoy, publicados), ["Sí", "No"])


if __name__ == "__main__":
    unittest.main()
