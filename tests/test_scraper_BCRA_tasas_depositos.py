import os
from datetime import date, datetime
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import pandas as pd

from scrapers import scraper_BCRA_tasas_depositos as scraper


class _HojaFalsa:
    """Lo que ``leer_libro`` usa de una hoja de xlrd."""

    def __init__(self, nombre: str, encabezado: dict[int, list[str]], codigos: list[str],
                 filas: list[list[object]]) -> None:
        self.name = nombre
        self.ncols = 3 + len(codigos)
        self.merged_cells: list[tuple[int, int, int, int]] = []
        self._celdas: dict[tuple[int, int], object] = {}
        for fila, textos in encabezado.items():
            for desplazamiento, texto in enumerate(textos):
                self._celdas[(fila, 3 + desplazamiento)] = texto
        self._celdas[(scraper.FILA_CODIGOS, 2)] = "fecha"
        for columna, codigo in enumerate(codigos, 3):
            self._celdas[(scraper.FILA_CODIGOS, columna)] = codigo
        for desplazamiento, fila in enumerate(filas):
            for columna, valor in enumerate(fila, 2):
                self._celdas[(scraper.FILA_DATOS + desplazamiento, columna)] = valor
        self.nrows = scraper.FILA_DATOS + len(filas)

    def cell_value(self, fila: int, columna: int) -> object:
        return self._celdas.get((fila, columna), "")


class _LibroFalso:
    def __init__(self, hojas: list[_HojaFalsa]) -> None:
        self._hojas = {hoja.name: hoja for hoja in hojas}

    def sheet_names(self) -> list[str]:
        return list(self._hojas)

    def sheet_by_name(self, nombre: str) -> _HojaFalsa:
        return self._hojas[nombre]

    def unload_sheet(self, nombre: str) -> None:
        pass

    def release_resources(self) -> None:
        pass


def _hoja_totales(filas: list[list[object]], codigos: tuple[str, ...] = ("tanpes1", "tan327")) -> _HojaFalsa:
    rotulos = {"tanpes1": "Caja de ahorros", "tan327": "BADLAR", "tandol1": "Caja de ahorros en dólares"}
    return _HojaFalsa("Totales_diarios", {17: [rotulos[c] for c in codigos]}, list(codigos), filas)


def _hoja_estratos(anio: int) -> _HojaFalsa:
    return _HojaFalsa("Estra_dia", {17: ["Monto"]}, ["pasdes10"], [[anio * 10_000 + 103, 1_000.0]])


class LeerLibroTests(unittest.TestCase):
    def leer(self, anio: int, hojas: list[_HojaFalsa]):
        with mock.patch.object(scraper.xlrd, "open_workbook", return_value=_LibroFalso(hojas)):
            return scraper.leer_libro(Path(f"pas{anio}.xls"))

    def test_lee_codigos_fechas_y_nombres(self) -> None:
        hojas, metadatos = self.leer(2026, [
            _hoja_totales([[20260102.0, 7.75, 26.25], [20260105.0, ".", 26.5], ["", "", ""]]),
            _HojaFalsa("Observaciones", {}, [], []),
        ])
        datos = hojas[scraper._nombre_hoja_bd("Totales_diarios")]
        self.assertEqual(list(datos.columns), ["fecha", "tanpes1", "tan327"])
        self.assertEqual(list(datos["fecha"]), [pd.Timestamp("2026-01-02"), pd.Timestamp("2026-01-05")])
        self.assertTrue(pd.isna(datos.loc[1, "tanpes1"]))
        self.assertEqual(set(metadatos), {"Totales_diarios|tanpes1", "Totales_diarios|tan327"})
        self.assertEqual(metadatos["Totales_diarios|tan327"][2], "Totales_diarios: BADLAR")

    def test_estratos_antes_de_2005_no_se_leen(self) -> None:
        # En 2000-2004 los códigos pasdes de las hojas Estra_dia* significan otra cosa.
        hojas, metadatos = self.leer(2004, [_hoja_totales([[20040102.0, 3.0, 4.0]]), _hoja_estratos(2004)])
        self.assertEqual(set(hojas), {scraper._nombre_hoja_bd("Totales_diarios")})
        self.assertNotIn("Estra_dia|pasdes10", metadatos)
        hojas, metadatos = self.leer(2005, [_hoja_estratos(2005)])
        self.assertIn("Estra_dia|pasdes10", metadatos)

    def test_codigo_repetido_en_una_hoja_es_un_error(self) -> None:
        hoja = _HojaFalsa("Totales_diarios", {}, ["tanpes1", "tanpes1"], [[20260102.0, 1.0, 2.0]])
        with self.assertRaises(ValueError):
            self.leer(2026, [hoja])


class UnionDeAniosTests(unittest.TestCase):
    """``construir_salida`` con varios libros, sin abrir ningún XLS."""

    def setUp(self) -> None:
        hoja = scraper._nombre_hoja_bd("Totales_diarios")
        fechas = lambda *dias: pd.to_datetime(list(dias))
        self.libros = {
            2024: ({hoja: pd.DataFrame({"fecha": fechas("2024-12-30", "2024-12-31"),
                                        "tanpes1": [1.0, 2.0], "tanviejo": [9.0, 9.5]})},
                   {"Totales_diarios|tanpes1": ("Totales_diarios", "tanpes1", "Totales_diarios: CA (2024)"),
                    "Totales_diarios|tanviejo": ("Totales_diarios", "tanviejo", "Totales_diarios: viejo")}),
            # El libro de 2025 repite el 31/12/2024 con otro valor: manda el más nuevo.
            2025: ({hoja: pd.DataFrame({"fecha": fechas("2024-12-31", "2025-01-02"),
                                        "tanpes1": [2.5, 3.0], "tan327": [None, 30.0]})},
                   {"Totales_diarios|tanpes1": ("Totales_diarios", "tanpes1", "Totales_diarios: CA"),
                    "Totales_diarios|tan327": ("Totales_diarios", "tan327", "Totales_diarios: BADLAR")}),
        }

    def construir(self, anios=(2025, 2024)):
        rutas = [Path(f"pas{anio}.xls") for anio in anios]
        with mock.patch.object(scraper, "leer_libro", side_effect=lambda ruta: self.libros[scraper.anio_de(ruta)]):
            return scraper.construir_salida(rutas)

    def test_une_fechas_y_manda_el_libro_mas_nuevo(self) -> None:
        hojas, _ = self.construir()
        datos = hojas[scraper._nombre_hoja_bd("Totales_diarios")]
        self.assertEqual(len(datos), 3)
        self.assertTrue(datos["fecha"].is_monotonic_increasing)
        self.assertEqual(datos["tanpes1"].tolist(), [1.0, 2.5, 3.0])
        self.assertEqual(datos["tanviejo"].tolist()[:1], [9.0])

    def test_identidad_estable_y_estado(self) -> None:
        _, inventario = self.construir()
        inventario = inventario.set_index("ID")
        self.assertEqual(set(inventario.index),
                         {"Totales_diarios|tanpes1", "Totales_diarios|tanviejo", "Totales_diarios|tan327"})
        self.assertFalse(inventario.index.duplicated().any())
        self.assertEqual(inventario.loc["Totales_diarios|tanpes1", "Estado"], "VIGENTE")
        self.assertEqual(inventario.loc["Totales_diarios|tanviejo", "Estado"], "DISCONTINUADA")
        # Nombre y archivo del libro más nuevo que trae la serie.
        self.assertEqual(inventario.loc["Totales_diarios|tanpes1", "Nombre serie"], "Totales_diarios: CA")
        self.assertEqual(inventario.loc["Totales_diarios|tanpes1", "Archivo origen"], "pas2025.xls")
        self.assertEqual(inventario.loc["Totales_diarios|tanviejo", "Archivo origen"], "pas2024.xls")
        self.assertEqual(inventario.loc["Totales_diarios|tanpes1", "Fecha inicio"], pd.Timestamp("2024-12-30"))
        self.assertEqual(inventario.loc["Totales_diarios|tan327", "Fecha inicio"], pd.Timestamp("2025-01-02"))
        self.assertEqual(inventario.loc["Totales_diarios|tanviejo", "Fecha fin"], pd.Timestamp("2024-12-31"))

    def test_la_identidad_no_depende_de_la_historia(self) -> None:
        _, solo_vigente = self.construir(anios=(2025,))
        _, con_historia = self.construir()
        claves = lambda inv: set(zip(inv["Código fuente"], inv["ID"], inv["Pestaña BD"], inv["Columna BD"]))
        self.assertLessEqual(claves(solo_vigente), claves(con_historia))


class DescargaTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.carpeta = Path(self._tmp.name)
        self.bajadas: list[str] = []

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _crear(self, anio: int, bajado: datetime) -> Path:
        ruta = scraper.ruta_anio(anio, self.carpeta)
        ruta.write_bytes(b"x")
        os.utime(ruta, (bajado.timestamp(), bajado.timestamp()))
        return ruta

    def descargar(self, hoy: date, publicados: set[int], primer_anio: int = 2022):
        def bajar(url: str, destino: Path) -> bool:
            self.bajadas.append(destino.name)
            if scraper.anio_de(destino) not in publicados:
                return False
            destino.write_bytes(b"x")
            return True
        with mock.patch.object(scraper, "PRIMER_ANIO", primer_anio), \
                mock.patch.object(scraper, "_bajar", side_effect=bajar), \
                mock.patch.object(scraper, "_excel_valido", side_effect=lambda ruta: ruta.is_file()):
            return scraper.descargar_libros(hoy=hoy, carpeta=self.carpeta)

    def test_anios_cerrados_se_bajan_una_vez(self) -> None:
        self._crear(2022, datetime(2023, 3, 1))
        self._crear(2023, datetime(2024, 5, 1))
        rutas = self.descargar(date(2024, 6, 1), {2022, 2023, 2024})
        self.assertEqual([r.name for r in rutas], ["pas2022.xls", "pas2023.xls", "pas2024.xls"])
        self.assertEqual(self.bajadas, ["pas2024.xls"])

    def test_copia_bajada_antes_del_cierre_se_renueva(self) -> None:
        self._crear(2022, datetime(2023, 3, 1))
        self._crear(2023, datetime(2023, 12, 20))
        self.descargar(date(2024, 6, 1), {2022, 2023, 2024})
        self.assertEqual(self.bajadas, ["pas2024.xls", "pas2023.xls"])

    def test_en_enero_sin_libro_nuevo_usa_el_anterior(self) -> None:
        self._crear(2022, datetime(2023, 3, 1))
        rutas = self.descargar(date(2024, 1, 3), {2022, 2023})
        self.assertEqual([r.name for r in rutas], ["pas2022.xls", "pas2023.xls"])
        self.assertEqual(self.bajadas[:2], ["pas2024.xls", "pas2023.xls"])

    def test_primer_anio_corta_la_historia(self) -> None:
        for anio in (2019, 2020, 2021):
            scraper.ruta_anio(anio, self.carpeta).write_bytes(b"x")
        with mock.patch.object(scraper, "PRIMER_ANIO", 2020), \
                mock.patch.object(scraper, "_excel_valido", side_effect=lambda ruta: ruta.is_file()):
            self.assertEqual([r.name for r in scraper.libros_locales(self.carpeta)], ["pas2020.xls", "pas2021.xls"])
        rutas = self.descargar(date(2021, 6, 1), {2021}, primer_anio=2020)
        self.assertEqual([r.name for r in rutas], ["pas2020.xls", "pas2021.xls"])
        self.assertNotIn("pas2019.xls", self.bajadas)

    def test_anio_cerrado_que_falta_se_saltea(self) -> None:
        rutas = self.descargar(date(2024, 6, 1), {2023, 2024})
        self.assertEqual([r.name for r in rutas], ["pas2023.xls", "pas2024.xls"])


class LibrosRealesTests(unittest.TestCase):
    def test_extrae_todas_las_hojas_y_codigos(self) -> None:
        libros = scraper.libros_locales()
        if not libros:
            self.skipTest("No hay copias locales de pasAAAA.xls")
        hojas, inventario = scraper.construir_salida(libros[-1])
        self.assertGreaterEqual(len(hojas), 19)
        self.assertGreater(len(inventario), 1_000)
        self.assertFalse(inventario[["Código fuente", "ID"]].duplicated().any())
        self.assertTrue(inventario["ID"].str.contains("|", regex=False).all())
        for datos in hojas.values():
            self.assertFalse(datos["fecha"].duplicated().any())
            self.assertTrue(datos["fecha"].is_monotonic_increasing)


if __name__ == "__main__":
    unittest.main()
