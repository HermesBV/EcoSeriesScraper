"""Indicadores IIEP de «Dollars Left Untouched»: restricción cambiaria e incertidumbre multidimensional.

La restricción se reconstruye de los eventos y se compara con los valores del documento. La
incertidumbre se calcula con los parámetros congelados y se compara con el índice publicado.
Base e índice, en una carpeta temporal.
"""

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd
from openpyxl import Workbook

from scrapers import scraper_IIEP_restriccion_cambiaria as restriccion
from scrapers import scraper_IIEP_incertidumbre as diario
from scrapers import semilla_IIEP_incertidumbre as incertidumbre
from tools import generar_codificacion, semillas

R = restriccion.COLUMNAS["r"]
INDICE = incertidumbre.COLUMNA_INDICE["principal"]
# Tabla tab:pca del documento: coeficientes del primer componente, redondeados a tres decimales. Los reproduce el
# Excel tal cual (``estimacion_del_excel``); la estimación publicada reconstruye EPU y Google Trends de 2026.
COEFICIENTES_DOCUMENTO = {
    "Volatilidad Blue": 0.368, "BAIBAR (Z)": 0.345, "GT (Z)": 0.335, "BADLAR (Z)": 0.322, "Incertidumbre IPC": 0.308,
    "IMV (GK - Z)": 0.307, "IPC (Z)": 0.291, "ICC (Z)": 0.286, "Volatilidad A3500": 0.270, "Brecha (Z)": 0.237,
    "EMBI (Z)": 0.147, "ICG (Z)": 0.104, "VIXCLS (Z)": 0.073, "EMBI Var (Z)": 0.066, "EPU (Z)": 0.055,
}


class RestriccionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.eventos = restriccion.leer_eventos()
        self.serie = restriccion.calcular(self.eventos).set_index("fecha")

    def valor(self, mes: str) -> float:
        return round(float(self.serie.loc[pd.Timestamp(mes), R]), 2)

    def test_reproduce_los_valores_del_documento(self) -> None:
        esperados = {"2011-09-01": 5, "2011-10-01": 50, "2012-07-01": 100, "2014-01-01": 91.67, "2016-08-01": 0,
                     "2019-09-01": 25, "2019-10-01": 90, "2020-09-01": 95.15, "2025-03-01": 96.92, "2025-04-01": 5}
        for mes, valor in esperados.items():
            self.assertEqual(self.valor(mes), valor, mes)
        self.assertEqual(round(restriccion.indice(90, 65), 2), 93.94)

    def test_muestra_del_documento_y_extension(self) -> None:
        documento = self.serie.loc["2006-01-01":"2026-08-01"]
        self.assertEqual(len(documento), 248)
        self.assertEqual(self.serie.index.max(), pd.Timestamp("2026-11-01"))
        self.assertTrue((self.serie.loc["2025-04-01":, R] == 5).all())

    def test_con_la_compra_suspendida_no_hay_recargo(self) -> None:
        suspendida = self.serie.loc["2012-07-01":"2013-12-01"]
        self.assertTrue((suspendida[R] == 100).all())
        self.assertTrue(suspendida[restriccion.COLUMNAS["t"]].isna().all())

    def test_las_reglas_rigen_al_ultimo_dia_del_mes(self) -> None:
        # A 5239 rige desde el 31/10/2011: octubre ya cuenta; el PAIS (28/12/2019) entra en diciembre.
        self.assertEqual(self.valor("2011-10-01"), 50)
        self.assertEqual(self.valor("2019-11-01"), 90)
        self.assertEqual(self.valor("2019-12-01"), round(100 - 10 / 1.3, 2))

    def test_revisado_hasta_corta_la_serie(self) -> None:
        eventos = copy.deepcopy(self.eventos)
        eventos["revisado_hasta"] = "2026-12-15"
        self.assertEqual(restriccion.calcular(eventos)["fecha"].max(), pd.Timestamp("2026-11-01"))
        eventos["revisado_hasta"] = "2026-12-31"
        self.assertEqual(restriccion.calcular(eventos)["fecha"].max(), pd.Timestamp("2026-12-01"))

    def test_eventos_desordenados_se_rechazan(self) -> None:
        eventos = copy.deepcopy(self.eventos)
        eventos["acceso"].reverse()
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / "eventos.json"
            ruta.write_text(json.dumps(eventos), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "orden de vigencia"):
                restriccion.leer_eventos(ruta)

    def test_nada_interno_en_el_json_ni_en_el_indice(self) -> None:
        crudo = restriccion.EVENTOS.read_text(encoding="utf-8")
        filas = restriccion.filas_indice(restriccion.calcular(self.eventos)).astype(str)
        for texto in ("rovisori", "Toledo", "repositorio de los autores"):
            self.assertNotIn(texto, crudo)
            self.assertFalse(filas.apply(lambda c: c.str.contains(texto)).any().any(), texto)

    def leer(self, eventos: dict, hoy: str = "2026-12-01") -> dict:
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / "eventos.json"
            ruta.write_text(json.dumps(eventos), encoding="utf-8")
            return restriccion.leer_eventos(ruta, hoy=pd.Timestamp(hoy))

    def test_errores_de_carga_en_el_json_frenan_antes_de_publicar(self) -> None:
        casos = [
            (lambda e: e["acceso"][-1].update(A=7), "escala"),
            (lambda e: e["acceso"][-1].update(A="5"), "tipo"),
            (lambda e: e["acceso"][-1].pop("norma"), "le falta"),
            (lambda e: e["impuestos"][5].update(percepcion=350), "tope"),           # 35 tipeado como 350
            (lambda e: e.update(revisado_hasta="2062-11-30"), "posterior a hoy"),
            (lambda e: e.update(revisado_hasta="2025-11-30"), "anterior al fin"),
        ]
        for cambiar, mensaje in casos:
            eventos = copy.deepcopy(self.eventos)
            cambiar(eventos)
            with self.assertRaisesRegex(ValueError, mensaje):
                self.leer(eventos)

    def test_la_historia_del_documento_esta_congelada(self) -> None:
        restriccion.controlar(self.serie.reset_index(), None)
        for cambio in ((3, 25), (-1, 50)):   # un puntaje histórico cambiado, o el 5 de 2025 tipeado como 50
            eventos = copy.deepcopy(self.eventos)
            eventos["acceso"][cambio[0]]["A"] = cambio[1]
            with self.assertRaisesRegex(ValueError, "historia del documento"):
                restriccion.controlar(restriccion.calcular(eventos), None)

    def test_revisado_hasta_no_va_hacia_atras(self) -> None:
        publicada = self.serie.reset_index()
        eventos = copy.deepcopy(self.eventos)
        eventos["revisado_hasta"] = "2026-10-15"
        with self.assertRaisesRegex(ValueError, "hacia atrás"):
            restriccion.controlar(restriccion.calcular(eventos), publicada)

    def test_tabla_de_eventos_una_fila_por_fecha(self) -> None:
        tabla = restriccion.tabla_eventos(self.eventos)
        self.assertTrue(tabla["fecha"].is_unique)
        abril = tabla.set_index("fecha").loc[pd.Timestamp("2025-04-14")]
        self.assertEqual(abril["Norma BCRA"], "Comunicación A 8226")
        self.assertEqual(abril["Recargo impositivo (T)"], 0)


def _parametros() -> dict:
    return incertidumbre.cargar_parametros()


def _mes_tipico(parametros: dict, desvios: float = 0.5) -> dict:
    """Un mes nuevo con cada variable a ``desvios`` desvíos de su media en la muestra, en su escala original."""
    p = parametros["versiones"]["principal"]
    return {v: m + desvios * d for v, m, d in zip(p["variables"], p["media"], p["desvio"])}


class IncertidumbreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.parametros = _parametros()
        self.referencia = incertidumbre.referencia(self.parametros)

    def test_los_parametros_salen_del_pca_de_la_muestra(self) -> None:
        for version, columnas in incertidumbre.VERSIONES.items():
            otra = incertidumbre.congelar_version(self.referencia.dropna(subset=columnas), columnas)
            guardada = self.parametros["versiones"][version]
            np.testing.assert_allclose(otra["coeficientes"], guardada["coeficientes"], atol=1e-12)
        principal = self.parametros["versiones"]["principal"]
        self.assertEqual(round(principal["varianza_pc1_pct"], 3), 41.257)
        self.assertEqual(round(self.parametros["versiones"]["reducida"]["varianza_pc1_pct"], 3), 51.971)
        self.assertEqual(round(self.parametros["versiones"]["gt"]["varianza_pc1_pct"], 3), 60.081)
        self.assertEqual(self.parametros["muestra"], {"desde": "2004-01", "hasta": "2026-04", "meses": 268})
        # El Excel sin reconstruir da la estimación del documento (38,8 %, 52,0 % y 60,4 %).
        excel = self.parametros["estimacion_del_excel"]
        self.assertEqual([round(excel[v]["varianza_pc1_pct"], 3) for v in ("principal", "reducida", "gt")],
                         [38.806, 51.971, 60.406])
        coeficientes = dict(zip(excel["principal"]["variables"], excel["principal"]["coeficientes"]))
        for variable, valor in COEFICIENTES_DOCUMENTO.items():
            self.assertEqual(round(coeficientes[variable], 3), valor, variable)

    def test_epu_reconstruido_y_google_trends_de_2026_en_su_columna(self) -> None:
        self.assertEqual(set(self.parametros["reconstruidos"]), {"EPU (Z)"})
        muestra = self.referencia.set_index("fecha")
        meses = pd.to_datetime(incertidumbre.MESES_2026)
        epu = muestra.loc[meses, "EPU (Z)"]
        historia = muestra.loc[:"2025-12-01", "EPU (Z)"]
        self.assertTrue((epu - historia.mean()).abs().max() < 5 * historia.std())   # ya no 6,6-7,0 (corrido)
        # Los términos son los del Excel: su promedio es el GT (Z) que usan la principal y la reducida.
        terminos = muestra.loc[meses, list(incertidumbre.VARIABLES_GT)]
        np.testing.assert_allclose(terminos.mean(axis=1), muestra.loc[meses, "GT (Z)"], atol=1e-12)

    def test_reproduce_el_indice_publicado(self) -> None:
        calculado = incertidumbre.calcular(self.referencia, self.parametros).set_index("fecha")
        for version, columna in incertidumbre.COLUMNA_INDICE.items():
            publicado = self.parametros["publicado"][version]
            fechas = pd.to_datetime(publicado["fecha"])
            np.testing.assert_allclose(calculado[columna].reindex(fechas), publicado["z"], atol=1e-9)
            self.assertEqual(int(calculado[columna].notna().sum()), len(fechas))   # 268 meses las tres
        contribuciones = calculado[[c for c in calculado if c.startswith("Contribución: ")]].dropna()
        self.assertEqual(contribuciones.shape, (268, 15))
        np.testing.assert_allclose(contribuciones.sum(axis=1), calculado[INDICE].dropna(), atol=1e-9)

    def con_mes_nuevo(self, valores: dict | None = None) -> pd.DataFrame:
        """La muestra renormalizada como z sobre una historia más larga, más un mes nuevo."""
        nuevo = self.referencia.copy()
        mes = {"fecha": pd.Timestamp("2026-05-01"), **_mes_tipico(self.parametros), **(valores or {})}
        nuevo = pd.concat([nuevo, pd.DataFrame([mes])], ignore_index=True)
        for variable in incertidumbre.VARIABLES:
            nuevo[variable] = (nuevo[variable] - 0.3) / 1.7
        return nuevo

    def test_un_mes_nuevo_no_cambia_la_historia(self) -> None:
        reanclado = incertidumbre.reanclar(self.con_mes_nuevo(), self.parametros)
        calculado = incertidumbre.calcular(reanclado, self.parametros).set_index("fecha")
        self.assertEqual(len(calculado), 269)
        base = incertidumbre.calcular(self.referencia, self.parametros).set_index("fecha")
        pd.testing.assert_frame_equal(calculado.iloc[:-1], base)
        # El mes nuevo usa los pesos congelados: cada variable a 0,5 desvíos de su media en la muestra.
        p = self.parametros["versiones"]["principal"]
        z = np.full(len(p["variables"]), 0.5)
        esperado = (z @ np.array(p["coeficientes"]) - p["media_pc1"]) / p["desvio_pc1"]
        self.assertAlmostEqual(calculado[INDICE].iloc[-1], esperado, places=9)

    def test_la_version_gt_sin_terminos_nuevos_queda_en_su_muestra(self) -> None:
        nuevo = self.con_mes_nuevo().drop(columns=list(incertidumbre.VARIABLES_GT))
        calculado = incertidumbre.calcular(incertidumbre.reanclar(nuevo, self.parametros), self.parametros)
        gt = calculado.set_index("fecha")[incertidumbre.COLUMNA_INDICE["gt"]].dropna()
        self.assertEqual((len(gt), gt.index.max()), (268, pd.Timestamp("2026-04-01")))

    def test_nada_antes_del_comienzo_de_la_muestra(self) -> None:
        previo = {"fecha": pd.Timestamp("2003-12-01"), **{v: 0.1 for v in incertidumbre.TODAS}}
        nuevo = pd.concat([pd.DataFrame([previo]), self.referencia], ignore_index=True)
        calculado = incertidumbre.calcular(incertidumbre.reanclar(nuevo, self.parametros), self.parametros)
        self.assertEqual(calculado["fecha"].min(), pd.Timestamp("2004-01-01"))

    def test_meses_repetidos_con_valores_distintos_frenan(self) -> None:
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / "repetido.xlsx"
            libro = Workbook()
            libro.active.title = incertidumbre.HOJA_ORIGEN
            libro.active.append(["Fecha", *incertidumbre.VARIABLES])
            for valor in (1.0, 2.0):
                libro.active.append([pd.Timestamp("2010-01-01").to_pydatetime(), *[valor] * len(incertidumbre.VARIABLES)])
            libro.save(ruta)
            with self.assertRaisesRegex(ValueError, "repetidos"):
                incertidumbre.leer_variables(ruta)

    def test_un_mes_incompleto_no_entra(self) -> None:
        reanclado = incertidumbre.reanclar(self.con_mes_nuevo({"GT (Z)": np.nan}), self.parametros)
        self.assertEqual(len(incertidumbre.calcular(reanclado, self.parametros)), 268)

    def test_un_valor_absurdo_frena_la_carga(self) -> None:
        reanclado = incertidumbre.reanclar(self.con_mes_nuevo({"EMBI (Z)": 17.24 * 1.7 + 0.3}), self.parametros)
        with self.assertRaisesRegex(ValueError, "error de carga"):
            incertidumbre.calcular(reanclado, self.parametros)

    def test_una_variable_rehecha_frena_la_carga(self) -> None:
        nuevo = self.con_mes_nuevo()
        nuevo["VIXCLS (Z)"] = np.sqrt(nuevo["VIXCLS (Z)"].abs())
        with self.assertRaisesRegex(ValueError, "VIXCLS"):
            incertidumbre.reanclar(nuevo, self.parametros)


class CargaTests(unittest.TestCase):
    """Las dos fuentes escriben su hoja y su índice en una base temporal."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        raiz = Path(self.tmp.name)
        self.bd = raiz / "BD.xlsx"
        libro = Workbook()
        libro.active.title = "Hoja ajena"
        libro.active.append(["fecha", "x"])
        libro.active.append([pd.Timestamp("2026-01-01").to_pydatetime(), 1.0])
        libro.save(self.bd)
        self.parches = [
            mock.patch.object(generar_codificacion, "DB_FILE", self.bd),
            mock.patch.object(generar_codificacion, "INDEX_FILE", raiz / "IndiceSeries.xlsx"),
            mock.patch.object(generar_codificacion, "TEMP_FILE", raiz / ".tmp.xlsx"),
            mock.patch.object(semillas, "CARPETA", raiz / "semillas"),
            mock.patch.object(semillas, "REGISTRO", raiz / "semillas" / "registro.json"),
            mock.patch.object(semillas, "ARCHIVO_BD", self.bd),
            mock.patch.object(restriccion, "ARCHIVO_BD", self.bd),
            mock.patch.object(diario, "ARCHIVO_BD", self.bd),
        ]
        for parche in self.parches:
            parche.start()
        self.raiz = raiz

    def tearDown(self) -> None:
        for parche in reversed(self.parches):
            parche.stop()
        self.tmp.cleanup()

    def indice(self) -> pd.DataFrame:
        return pd.read_excel(generar_codificacion.INDEX_FILE, sheet_name="Codificacion")

    def test_restriccion(self) -> None:
        restriccion.procesar()
        restriccion.procesar()   # dos veces: la segunda no deja restos
        serie = pd.read_excel(self.bd, sheet_name=restriccion.HOJA)
        self.assertEqual(len(serie), 251)
        self.assertEqual(serie[restriccion.COLUMNAS["t"]].isna().sum(), 18)   # 2012-07 a 2013-12
        self.assertEqual(len(pd.read_excel(self.bd, sheet_name=restriccion.HOJA_EVENTOS)), 20)
        self.assertEqual(len(pd.read_excel(self.bd, sheet_name="Hoja ajena")), 1)
        indice = self.indice()
        self.assertEqual(sorted(indice["ID"]), ["restriccion-a-m", "restriccion-r-m", "restriccion-t-m"])
        self.assertTrue((indice["Clasificación"] != "fuente").all())

    def test_incertidumbre_como_semilla(self) -> None:
        referencia = incertidumbre.referencia(_parametros())
        archivo = semillas.ruta(incertidumbre.CODIGO, incertidumbre.ARCHIVO)
        archivo.parent.mkdir(parents=True)
        libro = Workbook()
        hoja = libro.active
        hoja.title = incertidumbre.HOJA_ORIGEN
        columnas = list(incertidumbre.VARIABLES)
        hoja.append(["Fecha", *[c.replace("IMV (GK - Z)", "IMV    (GK - Z)") for c in columnas]])
        hoja.append(["%", *[0.05] * len(columnas)])   # la fila de pesos viejos del Excel
        for fila in referencia.itertuples(index=False):
            hoja.append([fila.fecha.to_pydatetime(), *fila[1:]])
        libro.save(archivo)
        entrada = semillas.cargar("semilla_IIEP_incertidumbre", paso="Hermes")
        self.assertEqual((entrada["desde"], entrada["hasta"], entrada["fechas"]), ("2004-01-01", "2026-04-01", 268))
        serie = pd.read_excel(self.bd, sheet_name=incertidumbre.HOJA)
        self.assertEqual(serie.shape, (268, 19))
        indice = self.indice()
        self.assertEqual(len(indice), 18)
        self.assertTrue((indice["Clasificación"] != "fuente").all())


    def test_el_scraper_diario_mantiene_la_historia_y_suma_el_mes_nuevo(self) -> None:
        parametros = _parametros()
        referencia = incertidumbre.referencia(parametros)
        mes = {"fecha": pd.Timestamp("2026-05-01"), **_mes_tipico(parametros)}
        nuevo = pd.concat([referencia, pd.DataFrame([mes])], ignore_index=True)
        for variable in incertidumbre.TODAS:   # como si vinieran de la fuente: otra escala
            nuevo[variable] = 2.0 * nuevo[variable] + 1.0
        resumen = diario.procesar(nuevo)
        self.assertEqual(resumen["principal"], "2026-05")
        serie = pd.read_excel(self.bd, sheet_name=incertidumbre.HOJA)
        serie["fecha"] = pd.to_datetime(serie["fecha"])
        historia = serie.set_index("fecha")[INDICE].loc[:"2026-04-01"]
        np.testing.assert_allclose(historia, parametros["publicado"]["principal"]["z"], atol=1e-9)

    def test_una_fuente_caida_no_falla_ni_borra_lo_publicado(self) -> None:
        parametros = _parametros()
        referencia = incertidumbre.referencia(parametros)
        mes = {"fecha": pd.Timestamp("2026-05-01"), **_mes_tipico(parametros)}
        completo = pd.concat([referencia, pd.DataFrame([mes])], ignore_index=True)
        diario.procesar(completo)
        sin_vix = completo.copy()
        sin_vix["VIXCLS (Z)"] = np.nan   # la fuente no respondió y no hay copia anterior
        resumen = diario.procesar(sin_vix)
        self.assertEqual(resumen["reducida"], "2026-05")   # la reducida no usa el VIX
        serie = pd.read_excel(self.bd, sheet_name=incertidumbre.HOJA)
        serie["fecha"] = pd.to_datetime(serie["fecha"])
        self.assertEqual(serie.dropna(subset=[INDICE])["fecha"].max(), pd.Timestamp("2026-05-01"))   # no se borró

    def test_sin_el_modulo_de_fuentes_no_falla(self) -> None:
        with mock.patch.dict(sys.modules, {"scrapers.iiep_incertidumbre_fuentes": None}):
            self.assertEqual(diario.procesar(), {})


if __name__ == "__main__":
    unittest.main()
