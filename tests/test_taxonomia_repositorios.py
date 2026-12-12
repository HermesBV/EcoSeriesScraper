"""Repositorios y serie preferida (tools/taxonomia/repositorios.py)."""

import unittest

import pandas as pd

from tools.taxonomia import repositorios as R

FECHAS = pd.date_range("2020-01-01", periods=12, freq="MS")


def fila(fuente, ident, **extra):
    base = {"Código fuente": fuente, "ID": ident, "Estado": "VIGENTE", "Área": "EMAE", "Nombre serie": "EMAE · Nivel general",
            "Frecuencia": "M", "Unidad": "Índice 2004=100", "Transformación": "Nivel", "Ajuste": "Original",
            "Tipo de medida": "Índice", "Moneda": "No aplica", "Escala": "No aplica",
            "Base de precios": "No aplica", "Geografía": "Argentina", "Pestaña BD": f"H-{fuente}", "Columna BD": ident,
            "Canal": "datos.gob.ar" if fuente == "datos.gob.ar" else "Descarga directa", "Al día": "Sí",
            "Fecha inicio": "2020-01-01", "Fecha fin": "2020-12-01"}
    base.update(extra)
    return base


def lector(valores):
    return lambda hoja, columnas: {c: valores[(hoja, c)] for c in columnas if (hoja, c) in valores}


class RepositoriosTests(unittest.TestCase):
    def test_iguales_con_redondeo_y_una_revision(self):
        a = pd.Series(range(100, 112), index=FECHAS, dtype=float)
        b = a.round(0) + 0.004
        self.assertTrue(R.iguales(a, b))
        self.assertFalse(R.iguales(a, a * 1.01))
        self.assertFalse(R.iguales(a.iloc[:3], b.iloc[:3]))  # pocas fechas en común

    def test_preferida_al_dia_y_del_productor(self):
        serie = pd.Series(range(100, 112), index=FECHAS, dtype=float)
        inventario = pd.DataFrame([
            fila("datos.gob.ar", "d1", **{"Fecha inicio": "2004-01-01"}),
            fila("indec-emae", "i1"),
            fila("datos.gob.ar", "d2", **{"Nombre serie": "EMAE · Otra cosa"}),
        ])
        valores = {("H-datos.gob.ar", "d1"): serie, ("H-indec-emae", "i1"): serie, ("H-datos.gob.ar", "d2"): serie}
        resultado = R.marcar(inventario, lector(valores))
        self.assertEqual(resultado["Preferida"].tolist(), ["No", "Sí", None])
        self.assertEqual(resultado.loc[0, "Repositorios"], "indec-emae|i1")
        self.assertIsNone(resultado.loc[2, "Repositorios"])
        self.assertEqual(resultado.loc[0, "Clave de concepto"], resultado.loc[1, "Clave de concepto"])

    def test_la_unidad_escrita_distinto_y_la_proporcion_no_separan(self):
        serie = pd.Series([1.5, 2.0, 2.5, 3.0, 2.1, 1.9, 2.2, 2.4], index=FECHAS[:8])
        inventario = pd.DataFrame([fila("datos.gob.ar", "d1", Unidad="Proporción (1 = 100%)"),
                                   fila("indec-ipc", "i1", Unidad="%")])
        valores = {("H-datos.gob.ar", "d1"): serie / 100, ("H-indec-ipc", "i1"): serie}
        self.assertEqual(R.marcar(inventario, lector(valores))["Preferida"].tolist(), ["No", "Sí"])

    def test_la_misma_serie_en_dos_cuadros_de_una_fuente(self):
        serie = pd.Series(range(100, 124), index=pd.date_range("2020-01-01", periods=24, freq="MS"), dtype=float)
        otra = serie.copy()
        otra.iloc[-1] = 50.0  # un cuadro con el último dato mal: 23 de 24 coinciden
        inventario = pd.DataFrame([fila("datos.gob.ar", "c2", **{"Pestaña BD": "H2"}), fila("datos.gob.ar", "c1")])
        valores = {("H2", "c2"): otra, ("H-datos.gob.ar", "c1"): serie}
        self.assertEqual(R.marcar(inventario, lector(valores))["Preferida"].tolist(), ["No", "Sí"])

    def test_al_dia_gana_al_productor(self):
        serie = pd.Series(range(100, 112), index=FECHAS, dtype=float)
        inventario = pd.DataFrame([fila("datos.gob.ar", "d1"), fila("indec-emae", "i1", **{"Al día": "No"})])
        valores = {("H-datos.gob.ar", "d1"): serie, ("H-indec-emae", "i1"): serie}
        self.assertEqual(R.marcar(inventario, lector(valores))["Preferida"].tolist(), ["Sí", "No"])

    def test_una_serie_que_la_web_no_publica_nunca_es_la_preferida(self):
        serie = pd.Series(range(100, 112), index=FECHAS, dtype=float)
        inventario = pd.DataFrame([
            fila("datos.gob.ar", "d1", **{"Catálogo ID": "sspm", "Dataset ID": "452", "Fecha inicio": "1990-01-01"}),
            fila("mecon-imig", "m1", **{"Al día": "No"})])
        valores = {("H-datos.gob.ar", "d1"): serie, ("H-mecon-imig", "m1"): serie}
        self.assertEqual(R.marcar(inventario, lector(valores))["Preferida"].tolist(), ["No", "Sí"])

    def test_valores_distintos_no_son_la_misma_serie(self):
        serie = pd.Series(range(100, 112), index=FECHAS, dtype=float)
        inventario = pd.DataFrame([fila("datos.gob.ar", "d1"), fila("indec-emae", "i1"),
                                   fila("indec-emae", "i2", Estado="EXCLUIDA")])
        valores = {("H-datos.gob.ar", "d1"): serie, ("H-indec-emae", "i1"): serie * 2, ("H-indec-emae", "i2"): serie}
        resultado = R.marcar(inventario, lector(valores))
        self.assertTrue(resultado["Preferida"].isna().all())
        self.assertTrue(pd.isna(resultado.loc[2, "Clave de concepto"]))

    def test_una_hoja_ilegible_no_corta(self):
        def falla(hoja, columnas):
            raise OSError("no se puede leer")
        inventario = pd.DataFrame([fila("datos.gob.ar", "d1"), fila("indec-emae", "i1")])
        self.assertTrue(R.marcar(inventario, falla)["Preferida"].isna().all())


if __name__ == "__main__":
    unittest.main()
