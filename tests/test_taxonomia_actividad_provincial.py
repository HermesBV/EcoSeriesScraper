"""Pruebas de las reglas de la actividad provincial del IIEP."""

from __future__ import annotations

import unittest

from scrapers import scraper_IIEP_actividad_provincial as scraper
from tools.taxonomia import Serie
from tools.taxonomia.actividad_provincial import INDICADOR, UNIDAD, clasificar


def serie(columna: str, variable: str, fuente: str = scraper.CODIGO, unidad: str = UNIDAD) -> Serie:
    return Serie(fuente=fuente, id=f"actividad-provincial-{columna}-m", nombre=f"Actividad Provincial · {columna}",
                 variable=variable, descripcion="", unidad=unidad, frecuencia="M",
                 archivo="sh_emae_actividad_base2004.xls", hoja="Tabla Letras", columna=columna,
                 dataset="Actividad Provincial", estado="VIGENTE")


class ActividadProvincialTests(unittest.TestCase):
    def test_las_28_series_cuelgan_del_indicador_con_su_jurisdiccion(self):
        import pandas as pd
        fechas = pd.DataFrame({"fecha": [pd.Timestamp("2022-01-01")], **{c: [1.0] for c in (*scraper.COLUMNAS, *scraper.AGREGADOS)}})
        filas = scraper.filas_indice(fechas)
        nombres = []
        for _, fila in filas.iterrows():
            c = clasificar(serie(fila["Columna BD"], fila["Variable"], unidad=fila["Unidad"]))
            self.assertIsNotNone(c, fila["ID"])
            self.assertEqual((c.tema, c.indicador, c.cobertura, c.apertura, c.unidad),
                             ("Actividad", INDICADOR, "", "", fila["Unidad"]))
            nombres.append(c.nombre)
        self.assertEqual(len(set(nombres)), 28)
        self.assertIn("Actividad Provincial · Tierra del Fuego", nombres)
        self.assertIn("Actividad Provincial · Nacional (agregado)", nombres)

    def test_otras_fuentes_no_aplican(self):
        self.assertIsNone(clasificar(serie("CABA", "actividad_provincial_caba", fuente="indec-emae")))
        self.assertIsNone(clasificar(serie("CABA", "otra_variable")))


if __name__ == "__main__":
    unittest.main()
