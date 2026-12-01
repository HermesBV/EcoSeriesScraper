"""Inflaciones Crónicas (IIEP): catálogo de brotes, y la inflación anual del Banco Mundial.

El JSON versionado se compara con los conteos de la planilla; el armado, la carga y el scraper se
prueban con planillas chicas inventadas, base e índice en una carpeta temporal y sin red. Los programas
de estabilización están en test_programas_estabilizacion.py.
"""

import http.server
import json
import tempfile
import threading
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

BROTES_CHICO = [
    ("2008-04-01", "Afghanistan", 0), ("1994-02-01", "Togo", None), ("1994-02-01", "Benin", 0),
    ("1962-04-01", "Argentina", 1), ("1964-01-01", "Syria", 1),
]
CONTEOS_CHICO = {"brotes": 5, "paises_brotes": 5, "cronicos": 2, "no_cronicos": 2, "sin_clasificar": 1}
# Lo que no puede aparecer en nada público: marcas de trabajo, la versión de 2024 del documento y el otro paper.
PROHIBIDAS = ("inferid", "parece", "†", "provisori", "confirmar", "332", "no documentada", "Waldman (2024)", "AAEP",
              "4771", "planilla de los autores", "Palazzo")


def planilla(ruta: Path, filas) -> Path:
    libro = Workbook()
    libro.active.title = "Sheet1"
    libro.active.append(["fecha", "pais", "cronica"])
    for fecha, pais, cronica in filas:
        libro.active.append([pd.Timestamp(fecha).to_pydatetime(), pais, cronica])
    libro.save(ruta)
    return ruta


class CatalogoVersionadoTests(unittest.TestCase):
    """El JSON del repo: lo que se publica tiene que decir lo que dice la planilla."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.datos = ic.leer_eventos()

    def test_conteos_de_la_planilla(self) -> None:
        self.assertEqual(self.datos["conteos"], ic.CONTEOS)
        self.assertEqual(ic.contar(self.datos), ic.CONTEOS)
        self.assertNotIn("programas", self.datos)

    def test_brotes_por_decada_como_la_propuesta(self) -> None:
        por_decada: dict[str, list[int]] = {}
        for brote in self.datos["brotes"]:
            fila = por_decada.setdefault(brote["fecha"][:3], [0, 0, 0])
            fila[{1: 0, 0: 1, None: 2}[brote["cronica"]]] += 1
        self.assertEqual(por_decada, {"196": [4, 8, 0], "197": [30, 41, 1], "198": [17, 34, 0], "199": [16, 32, 1],
                                      "200": [9, 38, 0], "201": [15, 17, 1], "202": [10, 11, 1]})

    def test_cita_de_waldman_2026(self) -> None:
        self.assertEqual(self.datos["autor"], "Joaquín Waldman")
        self.assertIn("Waldman, J. (2026)", self.datos["cita"])
        self.assertIn("IIEP-Baires", self.datos["cita"])
        for clave in ("_interno", "notas", "inferidos"):
            self.assertNotIn(clave, self.datos)

    def test_la_documentacion_publica_no_tiene_marcas(self) -> None:
        raiz = ic.EVENTOS.parents[2]
        for nombre in ("AGENTS.md", "README.md"):
            texto = (raiz / nombre).read_text(encoding="utf-8")
            seccion = texto[texto.index("## Inflaciones Crónicas"):]
            seccion = seccion[:seccion.index("\n## ", 4)]
            for marca in ("inferid", "se dedujo", "parece", "_interno", "†", "provisori", "Waldman (2024)", "AAEP", "332",
                          "4771", "planilla de los autores"):
                self.assertNotIn(marca, seccion, f"{nombre}: {marca}")

    def test_el_json_versionado_no_tiene_notas_de_trabajo(self) -> None:
        # EcoSeriesScraper es público: el JSON también es lo público.
        texto = ic.EVENTOS.read_text(encoding="utf-8")
        for marca in ("inferid", "se dedujo", "parece", "_interno", "†", "provisori", "confirmar", "Waldman (2024)",
                      "AAEP", "4771"):
            self.assertNotIn(marca, texto, marca)

    def test_definicion_de_no_cronico_de_waldman_2026(self) -> None:
        self.assertIn("el último mes que puede estar por encima del 20 % es el 23 después del inicio", ic.CRITERIO)
        self.assertIn("al menos 18 meses seguidos por debajo del 20 %", ic.CRITERIO)
        self.assertNotIn("3,5", ic.CRITERIO + ic.filas_indice(ic.brotes_por_anio(self.datos["brotes"])).to_string())

    def test_brotes_en_curso_de_la_tabla_a2(self) -> None:
        en_curso = [b for b in self.datos["brotes"] if b["en_curso"]]
        self.assertEqual(len(en_curso), 18)
        self.assertEqual(sum(b["cronica"] == 1 for b in en_curso), 17)
        self.assertEqual([b["pais"] for b in en_curso if b["cronica"] is None], ["Pakistán"])
        self.assertIn(("Argentina", "2007-08"), {(b["pais"], b["fecha"]) for b in en_curso})

    def test_nada_de_lo_publico_lleva_marcas_internas_ni_autoria(self) -> None:
        anual = ic.brotes_por_anio(self.datos["brotes"])
        datos_bm = bm.combinar({(i, 1970): 1.0 for i in bm.PAISES}, {i: range(1970, 1971) for i in bm.PAISES}, {})
        publico = [ic.tabla_brotes(self.datos), ic.filas_indice(anual), bm.filas_indice(datos_bm, "April 2025")]
        texto = " ".join(" ".join(map(str, tabla.columns)) + " " + tabla.astype(str).to_string() for tabla in publico)
        texto += self.datos["cita"] + self.datos["criterio"]
        for marca in PROHIBIDAS:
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

    def test_hoja_de_eventos_sin_fechas_repetidas(self) -> None:
        brotes = ic.tabla_brotes(self.datos)
        self.assertEqual(len(brotes), 286)
        self.assertTrue(brotes["fecha"].is_unique)
        self.assertTrue((brotes["fecha"].dt.day == brotes["Orden en el mes"]).all())   # el día es el orden, documentado
        self.assertEqual(brotes["Nota"].iloc[0], ic.NOTA_FECHA)
        self.assertTrue(brotes["Nota"].iloc[1:].eq("").all())
        self.assertTrue((pd.to_datetime(brotes["Mes"]).dt.to_period("M") == brotes["fecha"].dt.to_period("M")).all())


class _Crudos(unittest.TestCase):
    """Una planilla de brotes chica, en una carpeta temporal."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.carpeta = Path(self.tmp.name)
        self.excel = planilla(self.carpeta / ic.ARCHIVO, BROTES_CHICO)

    def tearDown(self) -> None:
        self.tmp.cleanup()


class ArmadoTests(_Crudos):
    def test_arma_y_ordena(self) -> None:
        datos = ic.armar(self.excel, CONTEOS_CHICO)
        self.assertEqual([b["fecha"] for b in datos["brotes"]], ["1962-04", "1964-01", "1994-02", "1994-02", "2008-04"])
        benin = next(b for b in datos["brotes"] if b["iso3"] == "BEN")
        self.assertEqual((benin["pais"], benin["latam"], benin["cronica"]), ("Benín", 0, 0))
        self.assertIsNone(next(b for b in datos["brotes"] if b["iso3"] == "TGO")["cronica"])

    def test_conteos_distintos_frenan(self) -> None:
        with self.assertRaisesRegex(ValueError, "conteos no coinciden"):
            ic.armar(self.excel)

    def test_pais_sin_traducir_frena(self) -> None:
        planilla(self.excel, [*BROTES_CHICO, ("2000-01-01", "Atlantis", 0)])
        with self.assertRaisesRegex(ValueError, "Atlantis"):
            ic.armar(self.excel, CONTEOS_CHICO)

    def test_ordinal_por_mes(self) -> None:
        fechas = ic._fecha_ordinal(["1994-02", "1994-02", "1994-03"])
        self.assertEqual([f.strftime("%Y-%m-%d") for f in fechas], ["1994-02-01", "1994-02-02", "1994-03-01"])
        with self.assertRaisesRegex(ValueError, "28"):
            ic._fecha_ordinal(["1994-02"] * 29)

    def test_el_json_se_escribe_una_fila_por_renglon(self) -> None:
        datos = ic.armar(self.excel, CONTEOS_CHICO)
        ruta = self.carpeta / "salida.json"
        ic.escribir(datos, ruta)
        self.assertEqual(json.loads(ruta.read_text(encoding="utf-8")), datos)
        self.assertIn('  {"fecha": "1962-04", "pais": "Argentina"', ruta.read_text(encoding="utf-8"))


class CargaTests(_Crudos):
    """Caso b con base e índice temporales: una hoja anual con 3 series y la hoja de eventos sin índice."""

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
        self.excel = destino / ic.ARCHIVO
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
        ic.escribir(ic.armar(self.excel), eventos)

    def test_carga_hojas_indice_y_registro(self) -> None:
        entradas = ic.cargar(paso="Hermes")
        hojas = pd.read_excel(self.bd, sheet_name=None)
        self.assertEqual(set(hojas), {"Otra M", ic.HOJA, ic.HOJA_BROTES})
        anual = hojas[ic.HOJA]
        self.assertEqual((anual["fecha"].min().year, anual["fecha"].max().year), (1962, 2008))
        self.assertEqual(anual[ic.COLUMNAS["total"]].sum(), 5)
        self.assertEqual(len(hojas[ic.HOJA_BROTES]), 5)
        indice = pd.read_excel(generar_codificacion.INDEX_FILE, sheet_name="Codificacion")
        propias = indice[indice["Código fuente"].eq(ic.CODIGO)]
        self.assertEqual(set(propias["Pestaña BD"]), {ic.HOJA})
        self.assertEqual(set(propias["Nombre serie"]), {"Brotes de inflación alta", "Brotes de inflación alta · Crónicos",
                                                         "Brotes de inflación alta · No crónicos"})
        self.assertTrue(propias["Fuente"].eq(ic.FUENTE).all())
        self.assertTrue(propias["Fuente"].str.endswith("drive.google.com/file/d/1vAyQdLk_ZBbBYNfLChCzK1EBDt7e-kGt/view").all())
        self.assertTrue(propias["Clasificación"].eq("taxonomía").all())
        self.assertEqual([e["archivo"] for e in entradas], [ic.ARCHIVO])

        ic.cargar(paso="Hermes")   # recargar no duplica filas ni entradas
        self.assertEqual(len(pd.read_excel(self.bd, sheet_name=ic.HOJA_BROTES)), 5)
        self.assertEqual(len(semillas.leer_registro()), 1)

    def test_crudo_que_no_da_el_json_frena(self) -> None:
        planilla(self.excel, [*BROTES_CHICO[:-1], ("1964-01-01", "Syria", 0)])
        with mock.patch.object(ic, "CONTEOS", {**CONTEOS_CHICO, "cronicos": 1, "no_cronicos": 3}):
            with self.assertRaisesRegex(ValueError, "conteos no coinciden|correr «armar»"):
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
        self.assertEqual((argentina.cobertura, argentina.apertura), ("Argentina", ""))
        self.assertEqual(argentina.nombre, "IPC · Nivel general · Argentina (var. % del promedio anual)")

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
        nueva = mock.Mock(status_code=200, headers={"ETag": '"abc"', "Last-Modified": "Tue, 1 Apr 2025"})
        nueva.iter_content.return_value = [b"v1"]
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
        self.assertIn("Nicaragua 1986–1994: CEPAL (IPC de Managua, promedio anual). 1981–1985 sin dato",
                      filas.loc["Nicaragua", "Descripción"])
        self.assertIn("CEPALSTAT", filas.loc["Nicaragua", "Fuente de valores"])
        self.assertIn("2014–2015", filas.loc["Argentina", "Descripción"])
        self.assertIn("abril de 2025", filas.loc["Bolivia", "Descripción"])
        self.assertTrue(filas["Institución"].eq("Banco Mundial").all())


class _Goteo(http.server.BaseHTTPRequestHandler):
    """Un servidor que promete 5 MB y manda de a un byte cada 0,1 s: nunca salta el timeout por lectura."""

    def do_GET(self) -> None:   # noqa: N802 (nombre de la biblioteca)
        self.send_response(200)
        self.send_header("Content-Length", str(5_000_000))
        self.end_headers()
        try:
            while True:
                self.wfile.write(b"P")
                self.wfile.flush()
                time.sleep(0.1)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args) -> None:
        pass


class _Entrega(http.server.BaseHTTPRequestHandler):
    contenido = b""

    def do_GET(self) -> None:   # noqa: N802
        self.send_response(200)
        self.send_header("Content-Length", str(len(self.contenido)))
        self.end_headers()
        self.wfile.write(self.contenido)

    def log_message(self, *args) -> None:
        pass


class DescargaConPlazoTests(unittest.TestCase):
    """Corte por reloj con un servidor local lento, y validación antes de reemplazar la copia."""

    def servidor(self, manejador) -> str:
        servidor = http.server.ThreadingHTTPServer(("127.0.0.1", 0), manejador)
        servidor.daemon_threads = True
        hilo = threading.Thread(target=servidor.serve_forever, daemon=True)
        hilo.start()
        self.addCleanup(servidor.server_close)
        self.addCleanup(servidor.shutdown)
        return f"http://127.0.0.1:{servidor.server_address[1]}/x"

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.carpeta = Path(self.tmp.name)

    def test_un_servidor_que_gotea_se_corta_por_reloj_y_se_usa_la_copia(self) -> None:
        url = self.servidor(_Goteo)
        ruta = self.carpeta / "hko.xlsx"
        inicio = time.monotonic()
        with self.assertRaises(bm.PlazoVencido):
            bm.bajar(url, ruta, plazo=1.0)
        self.assertLess(time.monotonic() - inicio, 10)
        ruta.write_bytes(b"copia buena")
        with mock.patch("builtins.print"):
            _, estado = bm.bajar(url, ruta, plazo=1.0)
        self.assertTrue(estado.startswith("copia"))
        self.assertEqual(ruta.read_bytes(), b"copia buena")

    def test_lo_invalido_no_pisa_la_copia(self) -> None:
        _Entrega.contenido = b"<html>error</html>"
        url = self.servidor(_Entrega)
        ruta = self.carpeta / "hko.xlsx"
        ruta.write_bytes(b"copia buena")
        with mock.patch("builtins.print"):
            _, estado = bm.bajar(url, ruta, plazo=10, validar=bm.validar_xlsx)
        self.assertTrue(estado.startswith("copia"))
        self.assertEqual(ruta.read_bytes(), b"copia buena")
        with mock.patch("builtins.print"):
            self.assertTrue(bm.bajar(url, self.carpeta / "wdi.json", plazo=10, validar=bm.validar_wdi)[1]
                            .startswith("copia") if (self.carpeta / "wdi.json").exists() else True)
        with self.assertRaises(ValueError):
            bm.validar_wdi(b'{"error": 1}')

    def test_lo_valido_se_guarda(self) -> None:
        _Entrega.contenido = json.dumps([{"page": 1}, []]).encode()
        url = self.servidor(_Entrega)
        ruta = self.carpeta / "wdi.json"
        self.assertEqual(bm.bajar(url, ruta, plazo=10, validar=bm.validar_wdi)[1], "bajado")
        self.assertEqual(json.loads(ruta.read_text()), [{"page": 1}, []])


class AvisosTests(unittest.TestCase):
    def test_el_uso_de_la_copia_se_avisa_en_mayusculas(self) -> None:
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / "wdi.json"
            ruta.write_text("[]")
            sesion = mock.Mock()
            sesion.get.side_effect = requests.ConnectionError("sin red")
            with mock.patch("builtins.print") as impresion:
                bm.bajar("u", ruta, 0.0, sesion)
            self.assertTrue(impresion.call_args.args[0].startswith("AVISO"))
            self.assertEqual(sesion.get.call_args.kwargs["timeout"], (20, 60))

    def test_el_calendario_tolera_el_atraso_del_dato_anual(self) -> None:
        from tools import calendario
        self.assertGreaterEqual(calendario.TOLERANCIA_CODIGO[("bm-inflacion", "A")], 900)

    def test_version_de_hko_en_castellano(self) -> None:
        self.assertEqual(bm.version_en_castellano("April 2025"), "abril de 2025")
        datos = bm.combinar({(i, 1970): 1.0 for i in bm.PAISES}, {i: range(1970, 1971) for i in bm.PAISES}, {})
        self.assertIn("versión de abril de 2025", bm.filas_indice(datos, "April 2025")["Descripción"].iloc[0])


class FuentesDeNicaraguaYCerosTests(unittest.TestCase):
    def test_cepal_para_nicaragua_y_wdi_para_los_ceros_de_hko(self) -> None:
        hko = {("NIC", 1987): 13109.5, ("NIC", 1980): 35.1, ("NIC", 1983): 33.6, ("NIC", 1988): 4775.2,
               ("ECU", 1971): 0.0, ("BOL", 1972): 0.0, ("ARG", 1971): 34.7, ("BOL", 1983): 1.0, ("BOL", 1988): 1.0}
        wdi = {("ECU", 1971): 9.5, ("ARG", 1971): 99.0}
        cepal = {("NIC", 1987): 911.5, ("NIC", 1980): 24.8, ("NIC", 1983): 25.0}
        datos = bm.combinar(hko, {i: range(1970, 1990) for i in bm.PAISES}, wdi, cepal).set_index("fecha")
        self.assertEqual(datos.loc["1987-01-01", "Nicaragua"], 911.5)
        self.assertEqual(datos.loc["1987-01-01", "Fuente: Nicaragua"], bm.FUENTES["CEPAL"])
        self.assertEqual(datos.loc["1980-01-01", "Nicaragua"], 35.1)   # antes de 1981, HKO
        self.assertTrue(pd.isna(datos.loc["1983-01-01", "Nicaragua"]))   # 1981–1985: sin dato (ni CEPAL ni HKO)
        self.assertTrue(pd.isna(datos.loc["1983-01-01", "Fuente: Nicaragua"]))
        self.assertTrue(pd.isna(datos.loc["1988-01-01", "Nicaragua"]))   # sin la CEPAL no vuelve a HKO
        self.assertEqual(datos.loc["1971-01-01", "Ecuador"], 9.5)
        self.assertIn("trae 0,0", datos.loc["1971-01-01", "Fuente: Ecuador"])
        self.assertEqual(datos.loc["1972-01-01", "Bolivia"], 0.0)   # sin WDI, el 0,0 queda
        self.assertEqual(datos.loc["1971-01-01", "Argentina"], 34.7)

    def test_si_la_cepal_falla_sin_copia_los_otros_paises_siguen(self) -> None:
        with tempfile.TemporaryDirectory() as carpeta, mock.patch.object(bm, "CARPETA", Path(carpeta)):
            sesion = mock.Mock()
            sesion.get.side_effect = requests.ConnectionError("sin red")
            with mock.patch("builtins.print") as impresion:
                self.assertEqual(bm.bajar_cepal(sesion), {})
            self.assertIn("AVISO BM inflación: sin datos de la CEPAL", impresion.call_args.args[0])
        datos = bm.combinar({("NIC", 1987): 13109.5, ("BOL", 1987): 14.6}, {i: range(1970, 1990) for i in bm.PAISES},
                            {}, {}).set_index("fecha")
        self.assertTrue(pd.isna(datos.loc["1987-01-01", "Nicaragua"]))
        self.assertEqual(datos.loc["1987-01-01", "Bolivia"], 14.6)

    def test_la_fuente_del_indice_de_nicaragua_nombra_a_la_cepal(self) -> None:
        datos = bm.combinar({(i, 1970): 1.0 for i in bm.PAISES}, {i: range(1970, 1971) for i in bm.PAISES}, {})
        filas = bm.filas_indice(datos).set_index("Columna BD")
        self.assertIn("CEPAL, CEPALSTAT (indicador 365)", filas.loc["Nicaragua", "Fuente"])
        self.assertNotIn("CEPAL", filas.loc["Bolivia", "Fuente"])

    def test_lee_cepalstat(self) -> None:
        with tempfile.TemporaryDirectory() as carpeta:
            dims = Path(carpeta) / "d.json"
            datos = Path(carpeta) / "x.json"
            miembros = [{"id": 1, "name": "Nicaragua"}, {"id": 2, "name": "Chile"}, {"id": 1990, "name": "1990"},
                        {"id": 1991, "name": "1991"}] + [{"id": 100 + m, "name": n} for n, m in bm.MESES_CEPAL.items()]
            dims.write_text(json.dumps({"body": {"dimensions": [{"members": miembros}]}}), encoding="utf-8")
            filas = [{"dim_208": 1, "dim_29117": a, "dim_515": 100 + m, "value": base * (1 + m / 100)}
                     for a, base in ((1990, 100.0), (1991, 200.0)) for m in range(1, 13)]
            filas.append({"dim_208": 2, "dim_29117": 1991, "dim_515": 101, "value": 1.0})
            datos.write_text(json.dumps({"body": {"data": filas}}), encoding="utf-8")
            self.assertEqual({k: round(v, 6) for k, v in bm.leer_cepal(dims, datos).items()}, {("NIC", 1991): 100.0})


if __name__ == "__main__":
    unittest.main()
