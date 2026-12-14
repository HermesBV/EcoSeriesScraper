import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

import pandas as pd
import requests

from scrapers import scraper_BCRA_indices_tipo_cambio as scraper


class ScraperBCRAIndicesTests(unittest.TestCase):
    def test_construye_todas_las_series_publicadas(self) -> None:
        archivos = {nombre: scraper.CARPETA_FUENTE / nombre for nombre in scraper.EXCEL_URLS}
        if not all(ruta.exists() for ruta in archivos.values()):
            self.skipTest("No están las copias locales de los Excel BCRA")
        hojas, inventario = scraper.construir_salida(archivos)
        self.assertEqual(set(hojas), scraper.HOJAS_ADMINISTRADAS)
        self.assertEqual(len(inventario), 73)
        self.assertFalse(inventario[["Código fuente", "ID"]].duplicated().any())
        mensual = hojas["BCRA ITCRM M"]
        self.assertTrue((mensual["fecha"].dt.day == 1).all())
        self.assertIn("ITCRB Estados Unidos", mensual.columns)

    def test_ante_403_reintenta_con_cabeceras_de_navegador(self) -> None:
        def respuesta(estado: int) -> MagicMock:
            r = MagicMock()
            r.__enter__.return_value = r
            r.iter_content.return_value = [b"xlsx"]
            if estado != 200:
                r.raise_for_status.side_effect = requests.HTTPError(response=MagicMock(status_code=estado))
            return r

        sesion = MagicMock()
        sesion.__enter__.return_value = sesion
        sesion.get.side_effect = [respuesta(403), respuesta(200), respuesta(403), respuesta(200)]
        with TemporaryDirectory() as carpeta,                 patch.object(scraper, "CARPETA_FUENTE", Path(carpeta)),                 patch.object(scraper, "_sesion", return_value=sesion),                 patch.object(scraper, "_excel_valido", return_value=True):
            resultado = scraper.descargar_excels()
            self.assertEqual(set(resultado), set(scraper.EXCEL_URLS))
            self.assertTrue(all(ruta.read_bytes() == b"xlsx" for ruta in resultado.values()))
        cabeceras = [llamada.kwargs.get("headers") for llamada in sesion.get.call_args_list]
        self.assertEqual(cabeceras, [None, scraper.CABECERAS_NAVEGADOR] * 2)

    def test_identidad_heymann_es_estable(self) -> None:
        esperado = (
            "ITCRMSerie.xlsx|ITCRM y bilaterales prom. mens.|ITCRB Estados Unidos"
        )
        self.assertEqual(scraper.CODIGO_FUENTE, "bcra-itc")
        self.assertEqual(
            esperado,
            "ITCRMSerie.xlsx|ITCRM y bilaterales prom. mens.|ITCRB Estados Unidos",
        )


class FrescuraTests(unittest.TestCase):
    PAGINA = ('<a href="/archivos/Pdfs/PublicacionesEstadisticas/itcrm-serie.xlsx">Descargar la serie histórica (XLSX)</a>'
              '<a href="/archivos/Pdfs/PublicacionesEstadisticas/itcnm-serie.xlsx">Descargar</a>')

    def test_bajamos_los_libros_nuevos_con_el_nombre_local_de_siempre(self) -> None:
        self.assertEqual(set(scraper.EXCEL_URLS), {"ITCRMSerie.xlsx", "ITCNMSerie.xlsx"})
        self.assertTrue(scraper.EXCEL_URLS["ITCRMSerie.xlsx"].endswith("/itcrm-serie.xlsx"))
        self.assertIn("revisó datos anteriores", scraper.NOTA_REVISION)

    def test_sin_avisos_si_esta_al_dia_y_la_pagina_enlaza_los_libros(self) -> None:
        avisos = scraper.avisos_frescura(pd.Timestamp("2026-12-11"), hoy=pd.Timestamp("2026-12-14"), html=self.PAGINA)
        self.assertEqual(avisos, [])

    def test_aviso_si_el_diario_quedo_viejo(self) -> None:
        avisos = scraper.avisos_frescura(pd.Timestamp("2026-10-16"), hoy=pd.Timestamp("2026-12-12"), html=self.PAGINA)
        self.assertEqual(len(avisos), 1)
        self.assertIn("AVISO BCRA ITC: el ITCRM diario llega a 16/10/2026 (hace 57 días)", avisos[0])

    def test_aviso_si_la_pagina_enlaza_otros_libros(self) -> None:
        vieja = self.PAGINA.replace("itcrm-serie", "itcrm-serie-2027")
        avisos = scraper.avisos_frescura(pd.Timestamp("2026-12-11"), hoy=pd.Timestamp("2026-12-14"), html=vieja)
        self.assertEqual(len(avisos), 1)
        self.assertIn("la página ya no enlaza itcrm-serie.xlsx", avisos[0])


if __name__ == "__main__":
    unittest.main()
