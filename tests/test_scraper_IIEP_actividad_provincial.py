"""Actividad provincial IIEP contra el Excel original («Actividad provincial .xlsx»).

Los fixtures (``tests/fixtures/actividad_provincial/``) salen del volcado de ese Excel:
``pesos_excel.csv`` (hoja «Relativo a empleo provincia», filas de letra), ``sa_excel.csv`` (hoja «EMAE S.E
VIENE DE R», columnas R..AF sin L, 2022-01 a 2026-09) e ``indice_excel.csv`` (hoja «2. Actividad
provincial», columnas B..AA). ``emae_letras.csv`` es el EMAE por letra del INDEC publicado el 20/11/2026,
para la corrida real con X-13, que se saltea si no hay binario.
"""

import os
import unittest
from pathlib import Path

import pandas as pd

from scrapers import scraper_IIEP_actividad_provincial as scraper
from scrapers.indec_workbooks import sheet_name

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "actividad_provincial"
# Rótulo del Excel -> columna de la base. El Excel usa otro orden y estos rótulos.
ROTULOS_EXCEL = {
    "Partidos de GBA": "Partidos del GBA", "Rio Negro": "Río Negro", "Tucuman": "Tucumán",
    "Nacional": scraper.NACIONAL, "Total": scraper.NACIONAL,
}


def leer(nombre: str, indice: str = "fecha") -> pd.DataFrame:
    # round_trip: el parser rápido de pandas redondea el último bit y la prueba de pesos exige 0.
    return pd.read_csv(FIXTURES / nombre, index_col=indice, parse_dates=indice == "fecha", float_precision="round_trip")


def excel(nombre: str, indice: str) -> pd.DataFrame:
    datos = leer(nombre, indice)
    datos = datos.rename(columns=lambda c: ROTULOS_EXCEL.get(c, c))
    return datos[list(scraper.COLUMNAS)] if set(scraper.COLUMNAS) <= set(datos.columns) else datos


def diferencia_relativa(calculado: pd.DataFrame, esperado: pd.DataFrame) -> float:
    calculado = calculado.set_index("fecha")[list(scraper.COLUMNAS)]
    return float(((calculado - esperado) / esperado).abs().max().max())


def x13_disponible() -> bool:
    from tools import x13
    try:
        x13.binario(descargar=False)
        return True
    except x13.X13NoDisponible:
        return False


class PonderacionesTests(unittest.TestCase):
    def test_pesos_de_empleo_identicos_al_excel(self):
        esperado = excel("pesos_excel.csv", "rama")
        calculado = scraper.pesos_empleo()
        self.assertEqual(list(calculado.columns), list(scraper.COLUMNAS))
        self.assertEqual(float((calculado - esperado).abs().max().max()), 0.0)

    def test_va_suma_uno_con_servicio_domestico(self):
        va = scraper.ponderacion_va()
        p = scraper.VAB_2004["P"] / (scraper.VAB_2004["TOTAL"] - scraper.VAB_2004["L"])
        self.assertAlmostEqual(va.sum() + p, 1.0, places=12)
        self.assertAlmostEqual(va["D"], 0.23504698911374103, places=15)
        self.assertAlmostEqual(p, 0.007785359321185529, places=15)

    def test_hoja_del_emae_es_la_del_scraper_indec(self):
        self.assertEqual(scraper.HOJA_EMAE, sheet_name("INDEC EMAE", "emae_actividad.xls", "Tabla Letras"))


class IndiceTests(unittest.TestCase):
    def test_con_la_sa_del_excel_reproduce_el_indice(self):
        sa = leer("sa_excel.csv")
        calculado = scraper.calcular_indice(sa)
        esperado = excel("indice_excel.csv", "fecha")
        self.assertEqual(list(calculado.columns), ["fecha", *scraper.COLUMNAS])
        self.assertEqual(len(calculado), 57)
        self.assertLess(diferencia_relativa(calculado, esperado), 1e-12)

    def test_nacional_es_el_emae_reagregado_por_va(self):
        sa = leer("sa_excel.csv")
        nacional = scraper.calcular_indice(sa).set_index("fecha")[scraper.NACIONAL]
        directo = sa[list(scraper.LETRAS)] @ scraper.ponderacion_va()
        self.assertLess(float((nacional - directo).abs().max()), 1e-10)

    def test_rechaza_huecos_y_letras_faltantes(self):
        sa = leer("sa_excel.csv")
        with self.assertRaisesRegex(ValueError, "letras"):
            scraper.calcular_indice(sa.drop(columns="K"))
        sa.iloc[5, 0] = float("nan")
        with self.assertRaisesRegex(ValueError, "huecos"):
            scraper.calcular_indice(sa)

    def test_lee_las_letras_de_la_hoja_del_emae_sin_l_ni_impuestos(self):
        hoja = pd.DataFrame({
            "fecha": pd.to_datetime(["2004-02-01", "2004-01-01"]),
            "A - Agricultura, ganadería, caza y silvicultura": [2.0, 1.0],
            **{f"{letra} - Rama": [2.0, 1.0] for letra in "BCDEFGHIJKLMNO"},
            "Impuestos netos de subsidios": [9.0, 9.0],
        })
        datos = scraper.leer_emae(hoja)
        self.assertEqual(list(datos.columns), list(scraper.LETRAS))
        self.assertEqual(datos.index.tolist(), [pd.Timestamp("2004-01-01"), pd.Timestamp("2004-02-01")])
        with self.assertRaisesRegex(ValueError, "no trae"):
            scraper.leer_emae(hoja.drop(columns="K - Rama"))

    def test_inventario_una_fila_por_serie_con_ids_estables(self):
        sa = leer("sa_excel.csv")
        filas = scraper.filas_indice(scraper.calcular_indice(sa))
        self.assertEqual(len(filas), 26)
        self.assertTrue(filas["ID"].is_unique)
        self.assertIn("actividad-provincial-tierra-del-fuego-m", set(filas["ID"]))
        self.assertIn("actividad-provincial-nacional-m", set(filas["ID"]))
        self.assertEqual(filas["Fecha inicio"].min(), pd.Timestamp("2022-01-01"))
        self.assertEqual(filas["Fecha fin"].max(), pd.Timestamp("2026-09-01"))
        self.assertTrue(filas["Código fuente"].eq(scraper.CODIGO).all())


class X13Tests(unittest.TestCase):
    def test_sin_binario_falla_claro(self):
        from tools import x13
        anterior = os.environ.get(x13.VARIABLE_ENTORNO)
        os.environ[x13.VARIABLE_ENTORNO] = "/no/existe/x13as_html"
        try:
            with self.assertRaises(x13.X13NoDisponible):
                x13.binario()
        finally:
            if anterior is None:
                os.environ.pop(x13.VARIABLE_ENTORNO)
            else:
                os.environ[x13.VARIABLE_ENTORNO] = anterior

    def test_datevalue_como_seasonal(self):
        from tools import x13
        import tempfile
        serie = pd.Series([1 / 3, 100.0], index=pd.period_range("2004-01", periods=2, freq="M"))
        with tempfile.TemporaryDirectory() as carpeta:
            archivo = Path(carpeta) / "x.dta"
            x13.escribir_datevalue(serie, archivo)
            self.assertEqual(archivo.read_text(), "2004 1 0.333333333333333\n2004 2 100\n")

    def test_rechaza_series_con_huecos(self):
        from tools import x13
        serie = pd.Series([1.0, None, 3.0], index=pd.date_range("2004-01-01", periods=3, freq="MS"))
        with self.assertRaisesRegex(ValueError, "huecos"):
            x13.a_periodo_mensual(serie)


@unittest.skipUnless(x13_disponible(), "sin binario X-13 (X13_BINARIO o la caché)")
class CorridaRealTests(unittest.TestCase):
    def test_x13_sobre_el_emae_vigente_reproduce_el_excel(self):
        original = leer("emae_letras.csv")
        calculado = scraper.calcular_indice(scraper.desestacionalizar(original))
        # La letra A se aparta por el binario (Windows contra Linux): 8,8e-5 relativo como máximo.
        self.assertLess(diferencia_relativa(calculado, excel("indice_excel.csv", "fecha")), 1e-4)


if __name__ == "__main__":
    unittest.main()
