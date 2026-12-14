"""Pruebas sin red del Merval de BYMA Data (empalme S&P → MSCI), su taxonomía y su hoja de coyuntura."""

from __future__ import annotations

import json
import unittest

import pandas as pd

from coyuntura.actualizador import mapeo
from scrapers import scraper_BYMA_merval as merval
from tools.taxonomia import Serie
from tools.taxonomia import byma_merval as reglas


def respuesta(filas: list[tuple[str, float, float, float, float]]) -> str:
    """Texto como el del gráfico de BYMA: t a la medianoche de Buenos Aires (03:00 UTC)."""
    t = [int((pd.Timestamp(f) + pd.Timedelta(hours=3)).tz_localize("UTC").timestamp()) for f, *_ in filas]
    return json.dumps({"s": "ok", "t": t, "o": [x[1] for x in filas], "h": [x[2] for x in filas],
                       "l": [x[3] for x in filas], "c": [x[4] for x in filas]})


# Valores reales de BYMA Data alrededor del cambio de administrador.
CAMBIO = [
    ("2026-10-15", 2835842.94, 2864156.41, 2798086.09, 2859051.19),
    ("2026-10-16", 2859051.19, 2880639.69, 2835603.73, 2848945.27),
    ("2026-10-19", 100000.00, 100430.29, 97624.81, 98214.66),
    ("2026-10-20", 98214.66, 100070.16, 97384.93, 97942.65),
]


class EmpalmeTests(unittest.TestCase):
    def test_parsea_fechas_de_buenos_aires_y_descarta_dias_invalidos(self) -> None:
        tabla = merval.parsear(respuesta(CAMBIO + [("2026-10-21", 0.0, 0.0, 0.0, 0.0)]))
        self.assertEqual(tabla.index.strftime("%Y-%m-%d").tolist(), ["2026-10-15", "2026-10-16", "2026-10-19", "2026-10-20"])
        self.assertTrue(merval.parsear('{"s": "no_data"}').empty)

    def test_empalme_sin_salto_en_el_cambio(self) -> None:
        hoja = merval.empalmar(merval.parsear(respuesta(CAMBIO)))
        self.assertAlmostEqual(merval.FACTOR_EMPALME, 28.4894527)
        # La apertura del 19/10 (la base 100.000) queda igual al cierre del 16/10.
        self.assertAlmostEqual(hoja.loc["2026-10-19", "Apertura"], 2848945.27, places=2)
        self.assertAlmostEqual(hoja.loc["2026-10-19", merval.VARIACION], (98214.66 / 100000 - 1) * 100, places=6)
        self.assertEqual(hoja.loc["2026-10-16", "Cierre"], 2848945.27)
        self.assertEqual(hoja.loc["2026-10-19", merval.PUBLICADO], 98214.66)

    def test_validar_frena_si_cambia_el_supuesto_del_empalme(self) -> None:
        merval.validar(merval.parsear(respuesta(CAMBIO)))
        otro_cierre = [CAMBIO[0], ("2026-10-16", 2859051.19, 2880639.69, 2835603.73, 2850000.00)] + CAMBIO[2:]
        with self.assertRaises(ValueError):
            merval.validar(merval.parsear(respuesta(otro_cierre)))
        ya_empalmada = CAMBIO[:2] + [("2026-10-19", 2848945.27, 2861204.0, 2781277.41, 2798081.91)]
        with self.assertRaises(ValueError):
            merval.validar(merval.parsear(respuesta(ya_empalmada)))


class TaxonomiaYCoyunturaTests(unittest.TestCase):
    def test_reglas_con_el_nombre_del_merval_de_datos_gob_ar(self) -> None:
        cierre = reglas.clasificar(Serie("byma-merval", "merval-cierre-d", "", "merval-cierre", "", "Índice (puntos)",
                                         "D", "", "MMSCI", "Cierre", "", "VIGENTE"))
        self.assertEqual((cierre.indicador, cierre.cobertura, cierre.nombre),
                         ("Índices bursátiles", "Generales", "Índice bursátil · Merval"))
        for _, (_, variable, _, _, _) in merval.SERIES.items():
            self.assertIsNotNone(reglas.clasificar(Serie("byma-merval", "", "", variable, "", "", "D", "", "", "", "", "")))

    def test_hoja_merval_agrega_sin_pisar_y_lleva_la_nota(self) -> None:
        hoja = next(h for h in mapeo.HOJAS if h.nombre == "Merval")
        self.assertEqual({c.modo for c in hoja.columnas.values()}, {"agregar"})
        self.assertEqual(hoja.columnas["D"].fuente.id, "merval-cierre-d")
        celda, texto = hoja.nota
        self.assertEqual(celda, "K1")
        self.assertIn("MSCI MERVAL", texto)
        self.assertIn("28,4894527", texto)


if __name__ == "__main__":
    unittest.main()
