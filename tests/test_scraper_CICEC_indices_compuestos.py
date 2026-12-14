"""Pruebas sin red del scraper del CICEc (ICA-ARG e ILA-ARG), su taxonomía y su calendario."""

from __future__ import annotations

import io
import math
import unittest
from contextlib import redirect_stdout
from datetime import date, datetime

import pandas as pd

from scrapers import scraper_CICEC_indices_compuestos as cicec
from tools.calendario import cicec as calendario
from tools.taxonomia import Serie, arbol, dimensiones
from tools.taxonomia import cicec as reglas

# Fragmento real de la página (enlace relativo y DATOS escapado como lo entrega Drupal).
PAGINA = (
    '<a href="/sites/default/files/base-datos-2026-10/Data_ARG_202609.xlsx">viejo</a>'
    '<a href="/sites/default/files/base-datos-2026-11/Data_ARG_202610.xlsx">Descargar</a>'
    '<script>const DATOS = {\\"orden\\":[\\"ICA\\",\\"ILA\\"],\\"indices\\":{\\"ICA\\":{\\"meta\\":{\\"etiqueta\\":'
    '\\"ICA-ARG\\",\\"generado\\":\\"27\\/11\\/2026\\"},\\"fechas\\":[\\"1994-01\\",\\"1994-02\\",\\"1994-03\\"],'
    '\\"recesion\\":[0,1,1],\\"series\\":{}}}}; const otro = 1;</script>'
)
TITULOS = ("", None, "ICA-ARG", "Tasa de cambio mensual ", "Tasa de cambio interanual",
           "Índice de difusíon de series coincidentes ", "ILA-ARG", "Tasa de cambio mensual ",
           "Tasa de cambio interanual", "Índice de difusión de series líderes", None, None)


def hoja(meses: int = 14, inicio_ila: int = 2) -> list[tuple]:
    """Hoja «CICEC» chica con la forma real: fecha decimal, tasas como fracción, «#N/A» al final."""
    filas = [("ÍNDICE",) + (None,) * 11, ("Serie", None, "Índice ICA") + (None,) * 9, TITULOS,
             ("Unidad  de medida", None, "Índice Base 2004=100", "%", "%", "(%)") + (None,) * 6]
    ica, ila = 86.0, 100.0
    for k in range(meses):
        anio, mes = 1994 + k // 12, k % 12 + 1
        fecha = float(f"{anio}.{mes:02d}")
        nuevo_ica = ica * 1.01
        fila = [fecha, "(p)" if k == meses - 1 else None, nuevo_ica, math.log(nuevo_ica / ica),
                None if k < 12 else 0.1268, 60.0]
        if k >= inicio_ila:
            nuevo_ila = ila * 1.02
            fila += [nuevo_ila, math.log(nuevo_ila / ila), None, 40.0]
            ila = nuevo_ila
        else:
            fila += ["#N/A"] * 4
        filas.append(tuple(fila) + (None, None))
        ica = nuevo_ica
    filas.append((1995.12, None) + ("#N/A",) * 8 + (None, None))
    return filas


class PaginaTests(unittest.TestCase):
    def test_toma_el_excel_mas_reciente_que_enlaza_la_pagina(self) -> None:
        url, mes = cicec.enlace_excel(PAGINA)
        self.assertEqual(mes, "202610")
        self.assertEqual(url, "https://cicec.ar/sites/default/files/base-datos-2026-11/Data_ARG_202610.xlsx")

    def test_sin_enlace_falla(self) -> None:
        with self.assertRaises(ValueError):
            cicec.enlace_excel("<html>sin archivo</html>")

    def test_recesiones_del_json_embebido(self) -> None:
        serie = cicec.recesiones(cicec.datos_embebidos(PAGINA))
        self.assertEqual(serie["fecha"].dt.strftime("%Y-%m").tolist(), ["1994-01", "1994-02", "1994-03"])
        self.assertEqual(serie[cicec.RECESION].tolist(), [0.0, 1.0, 1.0])

    def test_recesiones_con_valores_raros_fallan(self) -> None:
        datos = cicec.datos_embebidos(PAGINA)
        datos["indices"]["ICA"]["recesion"] = [0, 2, 1]
        with self.assertRaises(ValueError):
            cicec.recesiones(datos)


class HojaTests(unittest.TestCase):
    def test_fechas_decimales(self) -> None:
        self.assertEqual(cicec.fecha_decimal(2026.1), pd.Timestamp("2026-10-01"))
        self.assertEqual(cicec.fecha_decimal(2026.01), pd.Timestamp("2026-01-01"))
        self.assertEqual(cicec.fecha_decimal(2026.12), pd.Timestamp("2026-12-01"))
        self.assertIsNone(cicec.fecha_decimal("Meses"))
        self.assertIsNone(cicec.fecha_decimal(2026.13))

    def test_lee_la_hoja_tasas_en_porcentaje_y_sin_meses_vacios(self) -> None:
        tabla = cicec.leer_hoja(hoja())
        self.assertEqual(len(tabla), 14)   # 1995-12 (todo #N/A) no entra
        self.assertEqual(tabla["fecha"].iloc[0], pd.Timestamp("1994-01-01"))
        self.assertAlmostEqual(tabla["ICA-ARG, var. % mensual"].iloc[1], 100 * math.log(1.01))
        self.assertAlmostEqual(tabla["ICA-ARG, var. % interanual"].iloc[12], 12.68)
        self.assertTrue(pd.isna(tabla["ILA-ARG"].iloc[0]))
        self.assertEqual(tabla.loc[tabla["ILA-ARG"].notna(), "fecha"].min(), pd.Timestamp("1994-03-01"))

    def test_una_columna_corrida_falla(self) -> None:
        filas = hoja()
        filas[2] = TITULOS[:3] + ("Tasa de cambio interanual", "Tasa de cambio mensual ") + TITULOS[5:]
        with self.assertRaises(ValueError):
            cicec.leer_hoja(filas)

    def test_validar_compara_la_tasa_mensual_logaritmica_con_el_nivel(self) -> None:
        tabla = cicec.leer_hoja(hoja(inicio_ila=120))
        tabla.loc[tabla["ILA-ARG"].isna(), ["ILA-ARG"]] = None
        with redirect_stdout(io.StringIO()):
            cicec.validar(tabla.assign(**{"ILA-ARG": 100.0, "ILA-ARG, var. % mensual": 0.0}), hoy=date(2026, 12, 14))
        mal = tabla.copy()
        mal.loc[5, "ICA-ARG, var. % mensual"] = 9.0
        with self.assertRaises(ValueError):
            cicec.validar(mal.assign(**{"ILA-ARG": 100.0, "ILA-ARG, var. % mensual": 0.0}), hoy=date(2026, 12, 14))

    def test_avisa_si_el_ila_no_empieza_en_el_inicio_provisorio(self) -> None:
        tabla = cicec.leer_hoja(hoja())
        salida = io.StringIO()
        with redirect_stdout(salida):
            cicec.validar(tabla, hoy=date(2026, 12, 14))
        self.assertIn("AVISO CICEC: el ILA-ARG empieza en 1994-03", salida.getvalue())

    def test_inventario_dice_que_la_cita_y_el_inicio_del_ila_son_provisorios(self) -> None:
        tabla = cicec.leer_hoja(hoja()).merge(cicec.recesiones(cicec.datos_embebidos(PAGINA)), on="fecha", how="left")
        inv = cicec.inventario(tabla, "Data_ARG_202610.xlsx").set_index("ID")
        self.assertEqual(len(inv), 9)
        self.assertTrue(inv["Fuente"].str.contains("Cita provisoria").all())
        self.assertIn("inicio provisorio", inv.loc["ila-arg-m", "Descripción"])
        self.assertEqual(inv.loc["ica-arg-recesion-m", "Fuente de valores"], "JSON de la página del CICEc")
        self.assertTrue((inv["Código fuente"] == "cicec").all())


class TaxonomiaTests(unittest.TestCase):
    def serie(self, variable: str, unidad: str) -> Serie:
        return Serie("cicec", variable + "-m", "", variable, "", unidad, "M", "", "CICEC", "", "", "VIGENTE")

    def test_cada_serie_tiene_regla_y_lugar_en_el_arbol(self) -> None:
        for columna, (identificador, variable, _, unidad, _) in cicec.SERIES.items():
            with self.subTest(variable=variable):
                regla = reglas.clasificar(self.serie(variable, unidad))
                self.assertIsNotNone(regla)
                tema, subtema = arbol.ubicar(regla.indicador, regla.cobertura)
                self.assertEqual(tema, "Ciclo económico")
        self.assertEqual(arbol.ubicar("ICA-ARG"), ("Ciclo económico", "Indicadores compuestos"))
        self.assertEqual(arbol.ubicar("Índice de difusión del ciclo"), ("Ciclo económico", "Índices de difusión"))
        self.assertEqual(arbol.ubicar("Cronología del ciclo económico"), ("Ciclo económico", "Cronología"))

    def test_nombres_con_la_sigla_y_dimensiones(self) -> None:
        mensual = reglas.clasificar(self.serie("ica-arg-var-m", "%"))
        self.assertEqual(mensual.nombre, "Índice coincidente de actividad económica (ICA-ARG, var. % mensual)")
        medida = dimensiones.medir(mensual.nombre, "%", mensual.indicador)
        self.assertEqual((medida.transformacion, medida.ajuste), ("Variación mensual", "Desestacionalizada"))
        nivel = dimensiones.medir("Índice líder de actividad económica (ILA-ARG)", "Índice 2004=100", "ILA-ARG")
        self.assertEqual((nivel.transformacion, nivel.tipo, nivel.base_indice), ("Nivel", "Índice", "2004=100"))
        recesion = dimensiones.medir("Recesiones según el ICA-ARG", "Indicador 0/1 (1 = recesión, 0 = expansión)",
                                     "Cronología del ciclo económico")
        self.assertEqual((recesion.tipo, recesion.escala, recesion.ajuste), ("Otro", "No aplica", "Original"))

    def test_otra_fuente_no_entra(self) -> None:
        self.assertIsNone(reglas.clasificar(Serie("indec-emae", "x", "", "ica-arg", "", "", "M", "", "", "", "", "")))


class CalendarioTests(unittest.TestCase):
    def test_ultima_y_proxima_publicacion_del_excel(self) -> None:
        indice = [(None,) * 4, (None,) * 4, (None, None, "Última actualización:  ", datetime(2026, 11, 30)),
                  (None, None, "Próxima fecha de publicación: ", datetime(2026, 12, 30))]
        ultima, proxima = calendario.leer(indice, pd.Timestamp("2026-10-01"))
        self.assertEqual((ultima.fecha, ultima.periodo), (date(2026, 11, 30), pd.Timestamp("2026-10-01")))
        self.assertEqual((proxima.fecha, proxima.periodo), (date(2026, 12, 30), pd.Timestamp("2026-11-01")))
        self.assertEqual(proxima.titulo, "Índices compuestos del ciclo económico (ICA-ARG e ILA-ARG). Noviembre de 2026")
        self.assertEqual(proxima.codigos, ("cicec",))

    def test_sin_proxima_fecha_falla(self) -> None:
        with self.assertRaises(ValueError):
            calendario.leer([(None, None, "Última actualización:", datetime(2026, 11, 30))], pd.Timestamp("2026-10-01"))


if __name__ == "__main__":
    unittest.main()
