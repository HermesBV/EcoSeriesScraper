"""El árbol de temas (tools/taxonomia/arbol.py): cerrado, completo e igual en la v1 y la v2."""

import unittest
from pathlib import Path

import pandas as pd

from tools.taxonomia import arbol

# La misma huella está en la prueba gemela de la otra versión (SeriesScraper y
# SeriesMacrov2/scraper). Si cambia el árbol, se cambia en las dos y se actualiza acá.
HUELLA = "7fec77be67ee8d64fa79dd79dd1dc47c1a4fb611af7093641795f969a7acd2dd"


class ArbolTests(unittest.TestCase):
    def test_huella_igual_en_las_dos_versiones(self):
        self.assertEqual(arbol.huella(), HUELLA)

    def test_doce_temas_cada_uno_con_sus_subtemas(self):
        self.assertEqual(len(arbol.TEMAS), 12)
        self.assertEqual(tuple(arbol.SUBTEMAS), arbol.TEMAS)
        for tema, subtemas in arbol.SUBTEMAS.items():
            self.assertEqual(len(subtemas), len(set(subtemas)), tema)

    def test_cada_ubicacion_existe_en_el_arbol_y_no_es_prevista(self):
        destinos = list(arbol.UBICACION.values()) + [destino for *_, destino in arbol.EXCEPCIONES]
        for tema, subtema in destinos:
            self.assertIn(subtema, arbol.SUBTEMAS[tema], (tema, subtema))
            self.assertNotIn((tema, subtema), arbol.PREVISTOS)
        for tema, subtema in arbol.PREVISTOS:
            self.assertIn(subtema, arbol.SUBTEMAS[tema])

    def test_excepciones_de_indicadores_conocidos(self):
        for indicador, campo, _, _ in arbol.EXCEPCIONES:
            self.assertIn(indicador, arbol.UBICACION)
            self.assertIn(campo, ("cobertura", "apertura", "fuente"))

    def test_decisiones(self):
        u = arbol.ubicar
        self.assertEqual(u("Reservas internacionales"), ("Sector externo", "Reservas internacionales"))
        self.assertEqual(u("Expectativas", "REM", "IPC"), ("Precios", "Expectativas de inflación"))
        self.assertEqual(u("Expectativas", "REM", "Tipo de cambio nominal"), ("Ciclo económico", "Confianza y expectativas"))
        self.assertEqual(u("Expectativas", "Encuesta de expectativas de inflación"), ("Precios", "Expectativas de inflación"))
        self.assertEqual(u("Índices de difusión de las exportaciones"), ("Sector externo", "Exportaciones"))
        self.assertEqual(u("Tipo de cambio real", "Ponderadores"), ("Sector externo", "Tipo de cambio real y competitividad"))
        self.assertEqual(u("Obreros ocupados y horas trabajadas en la industria"), ("Trabajo e ingresos", "Empleo registrado"))
        self.assertEqual(u("IPC", "Estados Unidos", "", "fred-cpiaucsl"),
                         ("Economía internacional", "Estados Unidos y tasas internacionales"))
        self.assertEqual(u("Actividad Provincial"), ("Actividad y producto", "Actividad mensual"))
        self.assertIsNone(u("Indicador nuevo"))
        self.assertEqual(arbol.tema_actual("Moneda y sistema financiero"), "Dinero y bancos")

    def test_todo_indicador_del_indice_tiene_lugar(self):
        indice = _indice()
        if indice is None:
            self.skipTest("sin índice")
        publicadas = set(indice.loc[indice["Estado"].ne("EXCLUIDA"), "Área"].dropna())
        self.assertEqual(publicadas - set(arbol.UBICACION), set())


def _indice() -> pd.DataFrame | None:
    """El índice publicado: la tabla de la base (v2) o IndiceSeries.xlsx (v1)."""
    try:
        from tools import almacen
    except ImportError:
        ruta = Path(__file__).resolve().parents[1] / "IndiceSeries.xlsx"
        if not ruta.is_file():
            return None
        return pd.read_excel(ruta, sheet_name="Codificacion", usecols=["Área", "Estado"], dtype=str)
    if not almacen.ruta().is_file():  # no crear una base vacía sólo para mirar
        return None
    return almacen.leer_indice()


if __name__ == "__main__":
    unittest.main()
