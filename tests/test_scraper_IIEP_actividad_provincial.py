"""Actividad Provincial IIEP contra el Excel original («Actividad provincial .xlsx»).

Los fixtures (``tests/fixtures/actividad_provincial/``) salen del volcado de ese Excel:
``pesos_excel.csv`` (hoja «Relativo a empleo provincia», filas de letra), ``sa_excel.csv`` (hoja «EMAE S.E
VIENE DE R», columnas R..AF sin L, 2022-01 a 2026-09) e ``indice_excel.csv`` (hoja «2. Actividad
provincial», columnas B..AA). ``emae_letras.csv`` es el EMAE por letra del INDEC publicado el 20/11/2026,
para la corrida real con X-13, que se saltea si no hay binario.
"""

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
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
        self.assertEqual(list(calculado.columns), ["fecha", *scraper.COLUMNAS, *scraper.AGREGADOS])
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
        self.assertEqual(len(filas), 28)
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


    def test_instalacion_fallida_no_deja_temporales(self):
        from tools import x13
        for falla in ("chmod", "replace"):
            with self.subTest(falla=falla), tempfile.TemporaryDirectory() as carpeta:
                ruta = Path(carpeta) / x13.NOMBRE_BINARIO
                with mock.patch.object(Path, falla, side_effect=OSError("disco lleno")):
                    with self.assertRaises(OSError):
                        x13.escribir_ejecutable(b"binario", ruta)
                self.assertEqual(list(Path(carpeta).iterdir()), [])

    def test_instalacion_usa_un_temporal_unico_y_deja_solo_el_ejecutable(self):
        from tools import x13
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / x13.NOMBRE_BINARIO
            # Un temporal ajeno (otra instalación en curso, o el nombre fijo de antes) no se pisa.
            ajeno = Path(carpeta) / f"{x13.NOMBRE_BINARIO}.descarga"
            ajeno.write_bytes(b"otra")
            x13.escribir_ejecutable(b"binario", ruta)
            self.assertEqual(ruta.read_bytes(), b"binario")
            self.assertTrue(os.access(ruta, os.X_OK))
            self.assertEqual(ajeno.read_bytes(), b"otra")
            self.assertEqual(sorted(p.name for p in Path(carpeta).iterdir()), sorted([ruta.name, ajeno.name]))


class InsumoX13Tests(unittest.TestCase):
    """v1 lee el EMAE de BD.xlsx y v2 de SQLite: difieren en ~1e-14 y X-13 tiene que ver lo mismo."""

    def test_insumos_que_difieren_en_1e13_dan_la_misma_entrada_a_x13(self):
        from tools import x13
        original = leer("emae_letras.csv")
        signos = np.where(np.arange(original.size).reshape(original.shape) % 2 == 0, 1.0, -1.0)
        perturbado = original + 1e-13 * signos
        ultimo_bit = original.apply(lambda c: pd.Series(np.nextafter(c.to_numpy(), np.inf), index=c.index))
        self.assertGreater(float((perturbado - original).abs().max().max()), 5e-14)
        esperado = scraper.insumo_x13(original)
        for otro in (perturbado, ultimo_bit):
            insumo = scraper.insumo_x13(otro)
            pd.testing.assert_frame_equal(insumo, esperado, check_exact=True)
            with tempfile.TemporaryDirectory() as carpeta:
                for letra in scraper.LETRAS:
                    a, b = Path(carpeta) / "a.dta", Path(carpeta) / "b.dta"
                    x13.escribir_datevalue(x13.a_periodo_mensual(insumo[letra]), a)
                    x13.escribir_datevalue(x13.a_periodo_mensual(esperado[letra]), b)
                    self.assertEqual(a.read_bytes(), b.read_bytes(), letra)

    def test_el_redondeo_pierde_a_lo_sumo_5e10_relativo(self):
        original = leer("emae_letras.csv")
        relativa = ((scraper.insumo_x13(original) - original) / original).abs().max().max()
        self.assertEqual(scraper.CIFRAS_INSUMO_X13, 10)
        self.assertLessEqual(float(relativa), 5e-10)


class ProcesarTests(unittest.TestCase):
    def test_sin_x13_falla_y_no_escribe_nada(self):
        from tools import x13
        original = leer("emae_letras.csv")
        hoja = original.rename(columns=lambda letra: f"{letra} - Sección {letra}").reset_index()
        with tempfile.TemporaryDirectory() as carpeta, \
                mock.patch.dict(os.environ, {x13.VARIABLE_ENTORNO: "/no/existe/x13as_html"}), \
                mock.patch.object(scraper, "ARCHIVO_BD", Path(carpeta) / "BD.xlsx"), \
                mock.patch.object(scraper.lote, "leer_hoja", return_value=hoja), \
                mock.patch.object(scraper, "guardar_datos_preservando_formato") as guardar, \
                mock.patch.object(scraper, "generar") as generar:
            with self.assertRaises(x13.X13NoDisponible):
                scraper.procesar()
            guardar.assert_not_called()
            generar.assert_not_called()
            self.assertEqual(list(Path(carpeta).iterdir()), [])


@unittest.skipUnless(x13_disponible(), "sin binario X-13 (X13_BINARIO o la caché)")
class CorridaRealTests(unittest.TestCase):
    def test_x13_sobre_el_emae_vigente_reproduce_el_excel(self):
        # EMAE del .xls del INDEC a precisión completa; ``desestacionalizar`` lo redondea a
        # CIFRAS_INSUMO_X13 cifras. Así las 14 letras toman el camino de la corrida del Excel: el
        # máximo es 1,0e-9 (Tierra del Fuego). Sin el redondeo la A tomaba otros outliers (8,8e-5).
        original = leer("emae_letras.csv")
        calculado = scraper.calcular_indice(scraper.desestacionalizar(original))
        self.assertLessEqual(diferencia_relativa(calculado, excel("indice_excel.csv", "fecha")), 1e-6)


if __name__ == "__main__":
    unittest.main()


class AgregadosExcelTests(unittest.TestCase):
    """Total de Buenos Aires (columna BG) y cuenta de jurisdicciones por encima de junio 2022 (CE) del Excel."""

    def test_como_el_excel(self):
        indice = excel("indice_excel.csv", "fecha").reset_index()   # los niveles B:AA del Excel
        calculado = scraper.sumar_agregados(indice).set_index("fecha")
        esperado = leer("agregados_excel.csv")
        cuenta = esperado["jurisdicciones_por_encima"].dropna()
        self.assertEqual((len(cuenta), cuenta.index.min()), (49, pd.Timestamp("2022-07-01")))
        np.testing.assert_array_equal(calculado.loc[cuenta.index, scraper.POR_ENCIMA], cuenta)
        pba = esperado["pba_por_encima"].dropna()
        np.testing.assert_array_equal((calculado.loc[pba.index, scraper.TOTAL_BA] > 100).astype(int), pba)
        self.assertTrue(calculado.loc[:"2022-06-01", scraper.POR_ENCIMA].isna().all())
        self.assertAlmostEqual(calculado.loc["2022-06-01", scraper.TOTAL_BA], 100.0, places=12)
        self.assertTrue(calculado[scraper.POR_ENCIMA].dropna().between(0, 24).all())

    def test_el_indice_trae_las_dos_series_nuevas(self):
        indice = excel("indice_excel.csv", "fecha").reset_index()
        filas = scraper.filas_indice(scraper.sumar_agregados(indice)).set_index("ID")
        self.assertEqual(filas.loc["actividad-provincial-provincia-de-buenos-aires-total-m", "Unidad"],
                         scraper.UNIDAD_TOTAL_BA)
        self.assertEqual(filas.loc["actividad-provincial-jurisdicciones-por-encima-de-junio-2022-m", "Unidad"],
                         scraper.UNIDAD_POR_ENCIMA)
