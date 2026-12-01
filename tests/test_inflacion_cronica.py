"""Inflaciones crónicas y programas de estabilización (IIEP) y la inflación anual del Banco Mundial.

El JSON versionado se compara con los conteos del artículo y de la planilla; el armado, la carga y el
scraper se prueban con planillas chicas inventadas, base e índice en una carpeta temporal y sin red.
"""

import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd
import requests
from openpyxl import Workbook

from scrapers import scraper_BM_inflacion_anual as bm
from scrapers import semilla_IIEP_inflacion_cronica as ic
from tools import generar_codificacion, semillas
from tools.taxonomia import Serie, clasificar

# Tabla 1 del artículo: programas por país.
POR_PAIS = {"ARG": 12, "BOL": 5, "BRA": 7, "CHL": 3, "CRI": 1, "ECU": 3, "GTM": 1, "MEX": 2, "NIC": 5, "PER": 2,
            "DOM": 1, "URY": 2, "VEN": 2}
DURADERAS = {10, 17, 24, 27, 28, 31, 34, 39, 41, 42, 44, 46}
TRANSITORIAS = {1, 3, 4, 11, 30, 32, 33, 40}

PROGRAMAS_CHICO = (
    "n,pais,iso3,fecha,nombre,resultado,ancla\n"
    "1,Perú,PER,1985-08,,transitoria,cambiaria\n"
    "2,Perú,PER,1990-08,,duradera,otra\n"
    "3,República Dominicana,DOM,1990-08,,duradera,otra\n"
)
BROTES_CHICO = [
    ("2008-04-01", "Afghanistan", 0), ("1994-02-01", "Togo", None), ("1994-02-01", "Benin", 0),
    ("1962-04-01", "Argentina", 1), ("1964-01-01", "Syria", 1),
]
CONTEOS_CHICO = {"programas": 3, "paises_programas": 2, "duradera": 2, "transitoria": 1, "fracaso": 0,
                 "cambiaria": 1, "otra": 2, "brotes": 5, "paises_brotes": 5, "cronicos": 2, "no_cronicos": 2,
                 "sin_clasificar": 1}


def planilla(ruta: Path, filas) -> Path:
    libro = Workbook()
    libro.active.title = "Sheet1"
    libro.active.append(["fecha", "pais", "cronica"])
    for fecha, pais, cronica in filas:
        libro.active.append([pd.Timestamp(fecha).to_pydatetime(), pais, cronica])
    libro.save(ruta)
    return ruta


class CatalogoVersionadoTests(unittest.TestCase):
    """El JSON del repo: lo que se publica tiene que decir lo que dicen el artículo y la planilla."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.datos = ic.leer_eventos()

    def test_conteos_del_articulo_y_de_la_planilla(self) -> None:
        self.assertEqual(self.datos["conteos"], ic.CONTEOS)
        self.assertEqual(ic.contar(self.datos), ic.CONTEOS)

    def test_tabla_1_por_pais_y_tabla_2_por_programa(self) -> None:
        programas = self.datos["programas"]
        self.assertEqual({iso: sum(p["iso3"] == iso for p in programas) for iso in POR_PAIS}, POR_PAIS)
        self.assertEqual({p["n"] for p in programas if p["resultado"] == "duradera"}, DURADERAS)
        self.assertEqual({p["n"] for p in programas if p["resultado"] == "transitoria"}, TRANSITORIAS)
        bolivia = {p["n"]: p for p in programas if p["iso3"] == "BOL"}
        self.assertEqual((bolivia[16]["fecha"], bolivia[16]["resultado"]), ("1985-02", "fracaso"))
        self.assertEqual((bolivia[17]["nombre"], bolivia[17]["resultado"]), ("Nueva Política Económica", "duradera"))

    def test_una_duradera_por_pais_salvo_guatemala(self) -> None:
        duraderas = [p["iso3"] for p in self.datos["programas"] if p["resultado"] == "duradera"]
        self.assertEqual(sorted(duraderas), sorted(set(POR_PAIS) - {"GTM"}))

    def test_brotes_por_decada_como_la_propuesta(self) -> None:
        por_decada: dict[str, list[int]] = {}
        for brote in self.datos["brotes"]:
            fila = por_decada.setdefault(brote["fecha"][:3], [0, 0, 0])
            fila[{1: 0, 0: 1, None: 2}[brote["cronica"]]] += 1
        self.assertEqual(por_decada, {"196": [4, 8, 0], "197": [30, 41, 1], "198": [17, 34, 0], "199": [16, 32, 1],
                                      "200": [9, 38, 0], "201": [15, 17, 1], "202": [10, 11, 1]})

    def test_notas_corregidas(self) -> None:
        notas = " ".join(self.datos["notas"])
        self.assertNotIn("excluye", notas)
        self.assertIn("Ley N.º 306/1988", notas)
        self.assertIn("Equilibra", notas)
        self.assertIn("Anales de la LIX Reunión Anual de la AAEP, N.º 4771", self.datos["catalogo_brotes"])
        self.assertIn("cuenta 332 en 125 países", notas)   # anotación interna, no se publica
        self.assertEqual(self.datos["inferidos"], {"ancla": [16, 17, 35, 36]})   # anotación interna
        self.assertIn("no se publican", self.datos["_interno"])

    def test_nada_de_lo_publico_lleva_marcas_internas(self) -> None:
        anual = ic.brotes_por_anio(self.datos["brotes"])
        datos_bm = bm.combinar({(i, 1970): 1.0 for i in bm.PAISES}, {i: range(1970, 1971) for i in bm.PAISES}, {})
        publico = [ic.tabla_programas(self.datos), ic.tabla_brotes(self.datos), ic.filas_indice(anual),
                   bm.filas_indice(datos_bm, "April 2025")]
        texto = " ".join(" ".join(map(str, tabla.columns)) + " " + tabla.astype(str).to_string() for tabla in publico)
        for marca in ("inferid", "parece", "†", "provisori", "confirmar", "332", "no documentada"):
            self.assertNotIn(marca, texto, marca)

    def test_sin_clasificar_y_paises_traducidos(self) -> None:
        sin = sorted((b["pais"], b["fecha"]) for b in self.datos["brotes"] if b["cronica"] is None)
        self.assertEqual(sin, [("Libia", "1978-01"), ("Pakistán", "2022-06"), ("Siria", "2019-12"), ("Togo", "1994-02")])
        turquia = next(b for b in self.datos["brotes"] if b["pais_original"] == "Türkiye, Rep of")
        self.assertEqual((turquia["pais"], turquia["iso3"]), ("Turquía", "TUR"))
        self.assertEqual(sum(b["latam"] for b in self.datos["brotes"]), 64)

    def test_serie_anual(self) -> None:
        anual = ic.brotes_por_anio(self.datos["brotes"])
        self.assertEqual((anual["fecha"].min().year, anual["fecha"].max().year, len(anual)), (1961, 2022, 62))
        self.assertEqual(anual[ic.COLUMNAS["total"]].sum(), 286)
        self.assertEqual(anual[ic.COLUMNAS["cronicos"]].sum(), 101)
        mil994 = anual.set_index("fecha").loc[pd.Timestamp("1994-01-01")]
        self.assertGreaterEqual(mil994[ic.COLUMNAS["total"]], 7)
        self.assertTrue((anual[ic.COLUMNAS["total"]] >= anual[ic.COLUMNAS["cronicos"]]
                         + anual[ic.COLUMNAS["no_cronicos"]]).all())

    def test_hojas_de_eventos_sin_fechas_repetidas(self) -> None:
        programas, brotes = ic.tabla_programas(self.datos), ic.tabla_brotes(self.datos)
        self.assertEqual((len(programas), len(brotes)), (46, 286))
        self.assertTrue(programas["fecha"].is_unique and brotes["fecha"].is_unique)
        self.assertNotIn("Ancla inferida", programas.columns)
        mes = programas[programas["Mes"].eq("1990-08")]
        self.assertEqual(list(mes["fecha"].dt.day), [1, 2])
        self.assertTrue((pd.to_datetime(brotes["Mes"]).dt.to_period("M") == brotes["fecha"].dt.to_period("M")).all())


class _Crudos(unittest.TestCase):
    """Una planilla de brotes y una transcripción de programas chicas, en una carpeta temporal."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.carpeta = Path(self.tmp.name)
        self.excel = planilla(self.carpeta / ic.ARCHIVO, BROTES_CHICO)
        self.programas = self.carpeta / ic.ARCHIVO_PROGRAMAS
        self.programas.write_text(PROGRAMAS_CHICO, encoding="utf-8")

    def tearDown(self) -> None:
        self.tmp.cleanup()


class ArmadoTests(_Crudos):
    def test_arma_y_ordena(self) -> None:
        datos = ic.armar(self.excel, self.programas, CONTEOS_CHICO)
        self.assertEqual([b["fecha"] for b in datos["brotes"]], ["1962-04", "1964-01", "1994-02", "1994-02", "2008-04"])
        benin = next(b for b in datos["brotes"] if b["iso3"] == "BEN")
        self.assertEqual((benin["pais"], benin["latam"], benin["cronica"]), ("Benín", 0, 0))
        self.assertIsNone(next(b for b in datos["brotes"] if b["iso3"] == "TGO")["cronica"])
        self.assertIsNone(datos["programas"][0]["nombre"])

    def test_conteos_distintos_frenan(self) -> None:
        with self.assertRaisesRegex(ValueError, "conteos no coinciden"):
            ic.armar(self.excel, self.programas)

    def test_pais_sin_traducir_frena(self) -> None:
        planilla(self.excel, [*BROTES_CHICO, ("2000-01-01", "Atlantis", 0)])
        with self.assertRaisesRegex(ValueError, "Atlantis"):
            ic.armar(self.excel, self.programas, CONTEOS_CHICO)

    def test_dos_duraderas_en_un_pais_frenan(self) -> None:
        self.programas.write_text(PROGRAMAS_CHICO.replace("transitoria", "duradera"), encoding="utf-8")
        conteos = {**CONTEOS_CHICO, "duradera": 3, "transitoria": 0}
        with self.assertRaisesRegex(ValueError, "PER tiene 2"):
            ic.armar(self.excel, self.programas, conteos)

    def test_sin_columna_resultado_frena(self) -> None:
        self.programas.write_text("n,pais,iso3,fecha,nombre\n1,Perú,PER,1985-08,\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "resultado"):
            ic.armar(self.excel, self.programas, CONTEOS_CHICO)

    def test_ordinal_por_mes(self) -> None:
        fechas = ic._fecha_ordinal(["1994-02", "1994-02", "1994-03"])
        self.assertEqual([f.strftime("%Y-%m-%d") for f in fechas], ["1994-02-01", "1994-02-02", "1994-03-01"])
        with self.assertRaisesRegex(ValueError, "28"):
            ic._fecha_ordinal(["1994-02"] * 29)

    def test_el_json_se_escribe_una_fila_por_renglon(self) -> None:
        datos = ic.armar(self.excel, self.programas, CONTEOS_CHICO)
        ruta = self.carpeta / "salida.json"
        ic.escribir(datos, ruta)
        self.assertEqual(json.loads(ruta.read_text(encoding="utf-8")), datos)
        self.assertIn('  {"n": 1, "pais": "Perú"', ruta.read_text(encoding="utf-8"))


class CargaTests(_Crudos):
    """Caso b con base e índice temporales: una hoja anual con 3 series y dos hojas de eventos sin índice."""

    def setUp(self) -> None:
        super().setUp()
        self.bd = self.carpeta / "BD.xlsx"
        libro = Workbook()
        libro.active.title = "Otra M"
        libro.active.append(["fecha", "x"])
        libro.active.append([pd.Timestamp("2000-01-01").to_pydatetime(), 1.0])
        libro.save(self.bd)
        semilla = semillas.CARPETA.name
        destino = self.carpeta / semilla / ic.CODIGO
        destino.mkdir(parents=True)
        self.excel.replace(destino / ic.ARCHIVO)
        self.programas.replace(destino / ic.ARCHIVO_PROGRAMAS)
        self.excel, self.programas = destino / ic.ARCHIVO, destino / ic.ARCHIVO_PROGRAMAS
        eventos = self.carpeta / "inflacion_cronica.json"
        parches = [
            mock.patch.object(ic, "CONTEOS", CONTEOS_CHICO),
            mock.patch.object(ic, "EVENTOS", eventos),
            mock.patch.object(semillas, "CARPETA", self.carpeta / semilla),
            mock.patch.object(semillas, "REGISTRO", self.carpeta / semilla / "registro.json"),
            mock.patch.object(semillas, "ARCHIVO_BD", self.bd),
            mock.patch.object(generar_codificacion, "DB_FILE", self.bd),
            mock.patch.object(generar_codificacion, "INDEX_FILE", self.carpeta / "IndiceSeries.xlsx"),
            mock.patch.object(generar_codificacion, "TEMP_FILE", self.carpeta / ".tmp.xlsx"),
        ]
        for parche in parches:
            parche.start()
            self.addCleanup(parche.stop)
        ic.escribir(ic.armar(self.excel, self.programas), eventos)

    def test_carga_hojas_indice_y_registro(self) -> None:
        entradas = ic.cargar(paso="Hermes")
        hojas = pd.read_excel(self.bd, sheet_name=None)
        self.assertEqual(set(hojas), {"Otra M", ic.HOJA, ic.HOJA_PROGRAMAS, ic.HOJA_BROTES})
        anual = hojas[ic.HOJA]
        self.assertEqual((anual["fecha"].min().year, anual["fecha"].max().year), (1962, 2008))
        self.assertEqual(anual[ic.COLUMNAS["total"]].sum(), 5)
        self.assertEqual(len(hojas[ic.HOJA_BROTES]), 5)
        self.assertEqual(list(hojas[ic.HOJA_PROGRAMAS]["Mes"]), ["1985-08", "1990-08", "1990-08"])
        indice = pd.read_excel(generar_codificacion.INDEX_FILE, sheet_name="Codificacion")
        propias = indice[indice["Código fuente"].eq(ic.CODIGO)]
        self.assertEqual(set(propias["Pestaña BD"]), {ic.HOJA})
        self.assertEqual(set(propias["Nombre serie"]), {"Brotes de inflación alta", "Brotes de inflación alta · Crónicos",
                                                         "Brotes de inflación alta · No crónicos"})
        self.assertTrue(propias["Clasificación"].eq("taxonomía").all())
        self.assertEqual({e["archivo"] for e in entradas}, {ic.ARCHIVO, ic.ARCHIVO_PROGRAMAS})
        self.assertEqual(len(semillas.leer_registro()), 2)

        ic.cargar(paso="Hermes")   # recargar no duplica filas ni entradas
        self.assertEqual(len(pd.read_excel(self.bd, sheet_name=ic.HOJA_BROTES)), 5)
        self.assertEqual(len(semillas.leer_registro()), 2)

    def test_crudos_que_no_dan_el_json_frenan(self) -> None:
        self.programas.write_text(PROGRAMAS_CHICO.replace("1,Perú,PER,1985-08,,", "1,Perú,PER,1985-08,Plan X,"),
                                  encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "correr «armar»"):
            ic.cargar(paso="Hermes")


def serie(fuente: str, variable: str, columna: str) -> Serie:
    return Serie(fuente=fuente, id="x", nombre="x", variable=variable, descripcion="", unidad="%", frecuencia="A",
                 archivo="", hoja="", columna=columna, dataset="", estado="VIGENTE")


class TaxonomiaTests(unittest.TestCase):
    def test_inflacion_va_con_el_ipc(self) -> None:
        bolivia = clasificar(serie("bm-inflacion", "inflacion_ipc_bol", "Bolivia"))
        self.assertEqual((bolivia.tema, bolivia.indicador, bolivia.cobertura), ("Precios", "IPC", "Bolivia"))
        self.assertEqual(bolivia.nombre, "IPC · Nivel general · Bolivia (var. % del promedio anual)")
        argentina = clasificar(serie("bm-inflacion", "inflacion_ipc_arg", "Argentina"))
        self.assertEqual((argentina.cobertura, argentina.apertura), ("Nacional", "Nivel general"))
        self.assertEqual(argentina.nombre, "IPC · Nivel general (var. % del promedio anual)")

    def test_brotes(self) -> None:
        cronicos = clasificar(serie(ic.CODIGO, "brotes-inflacion-alta-cronicos", ic.COLUMNAS["cronicos"]))
        self.assertEqual((cronicos.indicador, cronicos.cobertura), ("Brotes de inflación alta", "Crónicos"))
        self.assertIsNone(clasificar(serie(ic.CODIGO, "otra-cosa", "x")))


class InflacionBancoMundialTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.carpeta = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_hko_en_su_rango_y_wdi_solo_fuera(self) -> None:
        hko = {("ARG", 1970): 13.6, ("ARG", 1971): 34.7, ("BOL", 1970): 3.9}   # BOL 1971: hueco, no se rellena
        wdi = {("BOL", 1969): 2.2, ("BOL", 1971): 99.0, ("BOL", 1972): 6.5, ("ARG", 1960): None}
        wdi = {k: v for k, v in wdi.items() if v is not None}
        hko[("ARG", 1970)] = 13.586899757385254   # float32 de HKO
        rangos = {iso3: range(1970, 1972) for iso3 in bm.PAISES}
        datos = bm.combinar(hko, rangos, wdi).set_index("fecha")
        self.assertEqual(list(datos.index.year), [1969, 1970, 1971, 1972])   # 1960–68 sin dato en nadie
        self.assertTrue(pd.isna(datos.loc["1971-01-01", "Bolivia"]))
        self.assertTrue(pd.isna(datos.loc["1971-01-01", "Fuente: Bolivia"]))
        self.assertEqual(datos.loc["1971-01-01", "Argentina"], 34.7)
        self.assertEqual(datos.loc["1970-01-01", "Argentina"], 13.5869)   # 7 cifras significativas
        self.assertEqual(datos.loc["1972-01-01", "Bolivia"], 6.5)
        self.assertEqual(datos.loc["1972-01-01", "Fuente: Bolivia"], "WDI (Banco Mundial)")
        self.assertEqual(datos.loc["1970-01-01", "Fuente: Bolivia"], "Ha, Kose y Ohnsorge (Banco Mundial)")
        self.assertEqual(list(datos.columns), [*bm.PAISES.values(), *(f"Fuente: {n}" for n in bm.PAISES.values())])

    def test_el_rango_de_hko_es_por_pais(self) -> None:
        rangos = {iso3: range(1970, 1972) for iso3 in bm.PAISES}
        rangos["VEN"] = range(1970, 1971)
        datos = bm.combinar({("VEN", 1970): 1.0, ("ARG", 1971): 2.0}, rangos,
                            {("VEN", 1971): 9.0, ("ARG", 1971): 99.0}).set_index("fecha")
        self.assertEqual(datos.loc["1971-01-01", "Venezuela"], 9.0)   # fuera del rango de HKO de Venezuela
        self.assertEqual(datos.loc["1971-01-01", "Argentina"], 2.0)   # dentro del de Argentina

    def test_lee_hko_y_su_version(self) -> None:
        libro = Workbook()
        libro.active.title = "Intro"
        libro.active.append(["A Cross-Country Database of Inflation"])
        libro.active.append(["Version: April 2025"])
        hoja = libro.create_sheet("hcpi_a")
        hoja.append(["Country Code", "IMF Country Code", "Country", "Indicator Type", "Series Name", 1970, 1971, None, "Note"])
        for iso3 in bm.PAISES:
            hoja.append([iso3, 1, iso3, "Inflation", "Headline Consumer Price Inflation", 10.0, 20.0, None, None])
        hoja.append(["USA", 111, "United States", "Inflation", "Headline Consumer Price Inflation", 5.7, 4.4])
        ruta = self.carpeta / "hko.xlsx"
        libro.save(ruta)
        valores, rangos, version = bm.leer_hko(ruta)
        self.assertEqual((rangos["ARG"], version, len(valores)), (range(1970, 1972), "April 2025", 26))
        self.assertNotIn(("USA", 1970), valores)

    def test_lee_wdi(self) -> None:
        ruta = self.carpeta / "wdi.json"
        ruta.write_text(json.dumps([{"page": 1, "pages": 1}, [
            {"countryiso3code": "ARG", "date": "2025", "value": None},
            {"countryiso3code": "BOL", "date": "1965", "value": 2.5},
            {"countryiso3code": "USA", "date": "1965", "value": 1.6},
        ]]), encoding="utf-8")
        self.assertEqual(bm.leer_wdi(ruta), {("BOL", 1965): 2.5})

    def sesion(self, respuesta=None, error=None):
        sesion = mock.Mock()
        sesion.get.side_effect = error
        sesion.get.return_value = respuesta
        return sesion

    def test_cache_semanal_y_condicional(self) -> None:
        ruta = self.carpeta / "hko.xlsx"
        nueva = mock.Mock(status_code=200, content=b"v1", headers={"ETag": '"abc"', "Last-Modified": "Tue, 1 Apr 2025"})
        self.assertEqual(bm.bajar("u", ruta, bm.UNA_SEMANA, self.sesion(nueva))[1], "bajado")
        sesion = self.sesion()
        self.assertEqual(bm.bajar("u", ruta, bm.UNA_SEMANA, sesion)[1], "reciente")
        sesion.get.assert_not_called()

        meta = json.loads(ruta.with_suffix(".xlsx.meta.json").read_text())
        meta["revisado"] = time.time() - 8 * 24 * 3600
        ruta.with_suffix(".xlsx.meta.json").write_text(json.dumps(meta))
        sesion = self.sesion(mock.Mock(status_code=304))
        self.assertEqual(bm.bajar("u", ruta, bm.UNA_SEMANA, sesion)[1], "sin cambios")
        cabeceras = sesion.get.call_args.kwargs["headers"]
        self.assertEqual((cabeceras["If-None-Match"], cabeceras["User-Agent"]), ('"abc"', "SeriesScraper/1.0"))
        self.assertEqual(ruta.read_bytes(), b"v1")

    def test_sin_red_usa_la_copia_o_falla(self) -> None:
        ruta = self.carpeta / "wdi.json"
        caida = self.sesion(error=requests.ConnectionError("sin red"))
        with self.assertRaises(requests.ConnectionError):
            bm.bajar("u", ruta, 0.0, caida)
        ruta.write_text("[]")
        with mock.patch("builtins.print"):
            self.assertTrue(bm.bajar("u", ruta, 0.0, caida)[1].startswith("copia"))

    def test_indice_con_las_advertencias(self) -> None:
        datos = bm.combinar({(iso3, 1970): 1.0 for iso3 in bm.PAISES}, {i: range(1970, 1971) for i in bm.PAISES}, {})
        filas = bm.filas_indice(datos, "April 2025").set_index("Columna BD")
        self.assertEqual(len(filas), 13)
        self.assertIn("INDEC intervenido", filas.loc["Argentina", "Descripción"])
        self.assertIn("La CEPAL ubica el pico de la hiperinflación en 1988", filas.loc["Nicaragua", "Descripción"])
        self.assertIn("2014–2015", filas.loc["Argentina", "Descripción"])
        self.assertIn("April 2025", filas.loc["Bolivia", "Descripción"])
        self.assertTrue(filas["Institución"].eq("Banco Mundial").all())


if __name__ == "__main__":
    unittest.main()
