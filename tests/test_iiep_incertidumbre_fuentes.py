import datetime as dt
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd
import requests

from scrapers import iiep_incertidumbre_fuentes as fuentes
from tools import incertidumbre as inc


def _diaria(valores, inicio="2003-01-01") -> pd.Series:
    return pd.Series(valores, index=pd.bdate_range(inicio, periods=len(valores)), dtype=float)


def _mensual(valores, inicio="2003-01-01") -> pd.Series:
    return pd.Series(valores, index=pd.date_range(inicio, periods=len(valores), freq="MS"), dtype=float)


class TransformacionesTests(unittest.TestCase):
    def test_zscore_usa_desvio_muestral(self) -> None:
        z = inc.zscore(pd.Series([1.0, 2.0, 3.0]))
        self.assertEqual(z.tolist(), [-1.0, 0.0, 1.0])

    def test_volatilidad_a3500_es_del_logaritmo_del_nivel(self) -> None:
        rng = np.random.default_rng(1)
        a3500 = _diaria(np.exp(np.cumsum(rng.normal(0, 0.01, 120))))
        grilla = a3500.index[30:]
        x = inc.xVolA3500(a3500, grilla)
        esperado = np.log(np.log(a3500).rolling(22).std().reindex(grilla).resample("MS").mean())
        pd.testing.assert_series_equal(x, esperado.dropna(), check_names=False, check_freq=False)

    def test_volatilidad_blue_es_de_las_variaciones_en_la_grilla(self) -> None:
        rng = np.random.default_rng(2)
        blue = _diaria(np.exp(np.cumsum(rng.normal(0, 0.02, 120))))
        grilla = blue.index[::2]
        x = inc.xVolBlue(blue, grilla)
        en_grilla = np.log(blue.reindex(grilla)).diff()
        esperado = np.log(en_grilla.rolling(22).std().dropna().resample("MS").mean())
        pd.testing.assert_series_equal(x, esperado.dropna(), check_names=False, check_freq=False)

    def test_brecha_es_el_promedio_del_log_del_cociente(self) -> None:
        a3500 = _diaria([100.0] * 30)
        blue = _diaria([150.0] * 30)
        x = inc.xBrecha(blue, a3500, a3500.index)
        self.assertTrue(np.allclose(x, np.log(1.5)))

    def test_garman_klass(self) -> None:
        ohlc = pd.DataFrame({"open": [100.0], "high": [110.0], "low": [95.0], "close": [105.0]},
                            index=pd.to_datetime(["2026-07-01"]))
        esperado = 0.5 * np.log(110 / 95) ** 2 - (2 * np.log(2) - 1) * np.log(105 / 100) ** 2
        self.assertAlmostEqual(inc.garmanKlass(ohlc).iloc[0], esperado)

    def test_merval_pide_dias_suficientes_en_los_meses_nuevos(self) -> None:
        historia = _mensual([1e-4, 2e-4], inicio="2026-05-01")
        dias = pd.bdate_range("2026-07-01", "2026-08-03")
        ohlc = pd.DataFrame({"open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0}, index=dias)
        x = inc.xMerval(historia, ohlc)
        self.assertEqual([f"{f:%Y-%m}" for f in x.index], ["2026-05", "2026-06", "2026-07"])
        self.assertAlmostEqual(x.iloc[0], np.log(1e-4))

    def test_depurar_ohlc_saca_dias_absurdos_y_usa_el_cierre_anterior(self) -> None:
        ohlc = pd.DataFrame({"open": [10.0, 10.0, 10.0], "high": [11.0, 50.0, 12.0],
                             "low": [9.0, 9.0, 9.5], "close": [10.5, 10.0, 11.0]},
                            index=pd.bdate_range("2026-07-01", periods=3))
        limpio = inc.depurarOhlc(ohlc)
        self.assertEqual(len(limpio), 1)
        self.assertEqual(limpio["open"].iloc[0], 10.5)

    def test_confianza_invierte_el_signo(self) -> None:
        self.assertEqual(inc.xConfianza(_mensual([40.0, 45.0])).tolist(), [-40.0, -45.0])

    def test_epu_rellena_ceros_y_pondera(self) -> None:
        rng = np.random.default_rng(3)
        fechas = pd.date_range("2005-01-01", periods=36, freq="MS")
        epu = pd.DataFrame(np.exp(rng.normal(4, 0.3, (36, 4))), index=fechas, columns=list(inc.COLUMNAS_EPU))
        epu.loc["2005-08-01", "EPU_ARG_foreign"] = 0.0
        relleno = inc.rellenarCerosEpu(epu["EPU_ARG_foreign"])
        self.assertAlmostEqual(relleno["2005-08-01"], (epu["EPU_ARG_foreign"].iloc[6] + epu["EPU_ARG_foreign"].iloc[8]) / 2)
        x = inc.xEpu(epu, sustitutos={})
        tabla = epu.copy()
        tabla["EPU_ARG_foreign"] = relleno
        z = {c: inc.zscore(np.log(tabla[c])) for c in inc.COLUMNAS_EPU}
        esperado = (6 / 7) * (2 / 3 * z["EPU_ARG_local"] + 1 / 3 * z["EPU_ARG_foreign"]) \
            + (1 / 7) * (2 / 3 * z["EPU_BRA_local"] + 1 / 3 * z["EPU_BRA_foreign"])
        pd.testing.assert_series_equal(x, esperado, check_names=False)

    def test_trends_promedia_los_z_sin_reestandarizar(self) -> None:
        terminos = pd.DataFrame({"a": [0.0, 50.0, 100.0], "b": [10.0, 10.0, 40.0]},
                                index=pd.date_range("2004-01-01", periods=3, freq="MS"))
        x = inc.xGoogleTrends(terminos)
        esperado = (inc.zscore(terminos["a"]) + inc.zscore(terminos["b"])) / 2
        pd.testing.assert_series_equal(x, esperado, check_names=False, check_freq=False)

    def test_empalme_de_trends_por_razon(self) -> None:
        historia = _mensual([10.0, 20.0, 30.0, 40.0], inicio="2025-09-01")
        nueva = _mensual([5.0, 10.0, 15.0, 20.0, 25.0], inicio="2025-09-01")
        empalmada = inc.empalmarTrends(historia, nueva)
        self.assertEqual(empalmada.tolist(), [10.0, 20.0, 30.0, 40.0, 50.0])

    def test_un_empalme_flojo_de_trends_queda_avisado(self) -> None:
        import io
        from contextlib import redirect_stdout
        meses = pd.date_range("2021-01-01", periods=36, freq="MS")
        historia = pd.Series(np.r_[np.tile([10.0, 50.0], 17), [np.nan, np.nan]], index=meses)
        nueva = pd.Series(np.tile([50.0, 10.0], 18), index=meses, name="estres")   # al revés de la historia
        salida = io.StringIO()
        with redirect_stdout(salida):
            inc.empalmarTrends(historia, nueva)
        self.assertIn("AVISO incertidumbre: el empalme de Google Trends «estres» es flojo", salida.getvalue())
        bien = io.StringIO()
        with redirect_stdout(bien):
            inc.empalmarTrends(historia, (historia * 0.5).fillna(20.0).rename("estres"))
        self.assertEqual(bien.getvalue(), "")

    def test_ipc_empalma_historia_e_indec(self) -> None:
        historia = _mensual([0.01, 0.02], inicio="2016-11-01")
        indec = inc.variacionMensual(_mensual([100.0, 103.0, 106.09], inicio="2016-12-01"))
        empalme = inc.empalmarIpc(historia, indec)
        self.assertEqual(len(empalme), 4)
        self.assertAlmostEqual(empalme.iloc[-1], 0.03)
        self.assertAlmostEqual(empalme.iloc[1], 0.02)

    def test_ucsv_es_determinista_y_filtrado(self) -> None:
        rng = np.random.default_rng(4)
        inflacion = _mensual(0.02 + rng.normal(0, 0.005, 60))
        x = inc.xUcsv(inflacion)
        self.assertEqual(len(x), 60)
        self.assertTrue(np.isfinite(x).all())
        cortada = inc.xUcsv(inflacion.iloc[:40])
        pd.testing.assert_series_equal(x.iloc[:40], cortada)  # en t usa solo hasta t

    def test_ucsv_particulas_corre(self) -> None:
        rng = np.random.default_rng(5)
        tabla = inc.filtrarUcsvParticulas(_mensual(0.02 + rng.normal(0, 0.005, 40)), particulas=200)
        self.assertTrue((tabla["desvio_pronostico"] > 0).all())


class LecturaTests(unittest.TestCase):
    def setUp(self) -> None:
        self.carpeta = Path(tempfile.mkdtemp())

    def _archivo(self, nombre: str, texto: str) -> Path:
        ruta = self.carpeta / nombre
        ruta.write_text(texto, encoding="utf-8")
        return ruta

    def test_blue_toma_la_ultima_cotizacion_del_dia(self) -> None:
        ruta = self._archivo("blue.json", json.dumps([
            ["Fecha", "Compra", "Venta"], ["02-01-2026", "1.200,00", "1.220,00"],
            ["02-01-2026", "1.100,00", "1.120,00"], ["01-01-2026", "1.000,00", "1.010,00"]]))
        blue = fuentes.leerBlue(ruta)
        self.assertEqual(blue.tolist(), [1005.0, 1210.0])

    def test_riesgo_pais_y_merval_de_ambito(self) -> None:
        riesgo = fuentes.leerRiesgoPais(self._archivo("r.json", json.dumps(
            [["Fecha", "Puntos"], ["27-11-2026", "960,00"]])))
        self.assertEqual(riesgo.iloc[0], 960.0)
        merval = fuentes.leerMervalAmbito(self._archivo("m.json", json.dumps(
            [["Fecha", "Apertura", "Ultimo", "Var %", "Max.", "Min."],
             ["16-10-2026", "2.800.000,00", "2.843.310,56", "1,5%", "2.850.000,00", "2.790.000,00"]])))
        self.assertEqual(merval["close"].iloc[0], 2843310.56)

    def test_trends_multiline_descarta_el_mes_parcial(self) -> None:
        texto = ")]}',\n" + json.dumps({"default": {"timelineData": [
            {"time": "1072915200", "value": [0], "formattedValue": ["<1"]},
            {"time": "1075593600", "value": [42], "formattedValue": ["42"]},
            {"time": "1078099200", "value": [99], "formattedValue": ["99"], "isPartial": True}]}})
        serie = fuentes.parsearTrends(texto, "corralito")
        self.assertEqual(serie.tolist(), [fuentes.VALOR_MENOR_A_1, 42.0])
        self.assertEqual(serie.index[0], pd.Timestamp("2004-01-01"))

    def test_csv_de_la_web_de_trends(self) -> None:
        serie = fuentes.leerCsvTrends("Categoría: Todas las categorías\n\nMes,corralito: (Argentina)\n"
                                      "2004-01,<1\n2004-02,7\n")
        self.assertEqual(serie.name, "corralito")
        self.assertEqual(serie.tolist(), [0.5, 7.0])

    def test_byma(self) -> None:
        texto = json.dumps({"data": [{"symbol": "MMSCI", "date": "2026-11-30", "previousClosingPrice": 100,
                                      "highValue": 103, "minValue": 98, "closingPrice": 101}]})
        fila = fuentes.parsearByma(texto)
        self.assertEqual(fila.index[0], pd.Timestamp("2026-11-30"))
        self.assertEqual(fila.iloc[0].tolist(), [100.0, 103.0, 98.0, 101.0])


class DescargaTests(unittest.TestCase):
    def test_historico_de_byma_solo_msci_merval_y_dias_validos(self) -> None:
        dias = ["2026-10-16", "2026-10-19", "2026-10-20", "2026-12-01"]
        t = [int(pd.Timestamp(d).tz_localize("America/Argentina/Buenos_Aires").timestamp()) for d in dias]
        texto = json.dumps({"s": "ok", "t": t, "o": [2840000.0, 100000.0, 98214.66, 85000.0],
                            "h": [2880639.69, 100430.29, 99000.0, 87000.0], "l": [2835603.73, 97624.81, 97000.0, 84000.0],
                            "c": [2848945.27, 98214.66, 98500.0, 0.0], "v": [0, 0, 0, 0]})
        tabla = fuentes.parsearHistoriaByma(texto)
        self.assertEqual(list(tabla.index), [pd.Timestamp("2026-10-19"), pd.Timestamp("2026-10-20")])
        self.assertEqual(tabla.loc["2026-10-19", "open"], 100000.0)   # la base, no el cierre del S&P Merval
        self.assertTrue(fuentes.parsearHistoriaByma(json.dumps({"s": "no_data"})).empty)
        with self.assertRaisesRegex(ValueError, "error"):
            fuentes.parsearHistoriaByma(json.dumps({"s": "error"}))

    def test_byma_con_cierre_cero_es_un_dato_invalido(self) -> None:
        texto = json.dumps({"data": [{"symbol": fuentes.SIMBOLO_BYMA, "date": "2026-12-01", "previousClosingPrice": 85000.0,
                                      "highValue": 87371.83, "minValue": 85261.02, "closingPrice": 0}]})
        with self.assertRaisesRegex(ValueError, "inválido"):
            fuentes.parsearByma(texto)
        datos = pd.DataFrame({"open": [1.0, 1.0], "high": [2.0, 2.0], "low": [0.5, 0.5], "close": [1.5, 0.0]})
        self.assertEqual(fuentes._ohlcValido(datos).tolist(), [True, False])

    def test_una_pagina_de_error_no_pisa_la_copia(self) -> None:
        ruta = Path(tempfile.mkdtemp()) / "x.xls"
        ruta.write_bytes(b"<html>error</html>")
        with self.assertRaises(ValueError):
            fuentes._verificarFormato(ruta, "com3500.xls")
        ruta.write_bytes(b"\xd0\xcf\x11\xe0resto")
        fuentes._verificarFormato(ruta, "com3500.xls")

    def test_csv_manual_sin_mes_en_curso_y_celda_vacia_como_faltante(self) -> None:
        hoy = pd.Timestamp.today().to_period("M").to_timestamp()
        texto = f"Mes,panico: (Argentina)\n2004-01,\n2004-02,3\n{hoy:%Y-%m},80\n"
        serie = fuentes.leerCsvTrends(texto)
        self.assertEqual(len(serie), 2)
        self.assertTrue(np.isnan(serie.iloc[0]))

    def test_variables_no_saca_el_mes_en_curso(self) -> None:
        hoy = pd.Timestamp.today().to_period("M").to_timestamp()
        tabla = pd.DataFrame({"VIXCLS (Z)": [1.0, 2.0]}, index=[hoy - pd.DateOffset(months=1), hoy])
        originales = fuentes.insumos, fuentes.calcular
        fuentes.insumos, fuentes.calcular = (lambda refrescar: {}), (lambda datos, historia: tabla)
        try:
            self.assertEqual(len(fuentes.variables()), 1)
            self.assertEqual(len(fuentes.variables(mes_en_curso=True)), 2)
        finally:
            fuentes.insumos, fuentes.calcular = originales


def _respuesta(estado: int = 200, texto: str = "", url: str = "https://trends.google.com/x",
               cabeceras: dict | None = None) -> requests.Response:
    respuesta = requests.Response()
    respuesta.status_code, respuesta._content, respuesta.url = estado, texto.encode(), url
    respuesta.headers.update(cabeceras or {})
    return respuesta


class SesionFalsa:
    """Responde según la URL con lo que diga ``responder(url, params)``; anota cada pedido."""

    def __init__(self, responder) -> None:
        self.responder, self.pedidos, self.headers = responder, [], {}

    def __enter__(self) -> "SesionFalsa":
        return self

    def __exit__(self, *_) -> None:
        pass

    def get(self, url: str, params=None, timeout=None) -> requests.Response:
        self.pedidos.append((url, params))
        resultado = self.responder(url, params)
        if isinstance(resultado, Exception):
            raise resultado
        return resultado


def _serieTrends(valor: int) -> str:
    return ")]}',\n" + json.dumps({"default": {"timelineData": [
        {"time": "1072915200", "value": [valor], "formattedValue": [str(valor)]},
        {"time": "1075593600", "value": [valor + 1], "formattedValue": [str(valor + 1)]}]}})


class TrendsDescargaTests(unittest.TestCase):
    def setUp(self) -> None:
        self.esperas: list[float] = []
        self.semilla = fuentes.SEMILLA_TRENDS
        parches = [mock.patch.object(fuentes.time, "sleep", self.esperas.append),
                   mock.patch.object(fuentes, "CARPETA", Path(tempfile.mkdtemp())),
                   mock.patch.object(fuentes, "SEMILLA_TRENDS", Path(tempfile.mkdtemp())),
                   mock.patch("builtins.print")]
        for parche in parches:
            parche.start()
            self.addCleanup(parche.stop)

    def _pedir(self, *respuestas) -> tuple[requests.Response | None, SesionFalsa]:
        cola = list(respuestas)
        sesion = SesionFalsa(lambda url, params: cola.pop(0))
        return fuentes._pedirTrends(sesion, fuentes.URL_TRENDS_SERIE, None), sesion

    def test_reintenta_5xx_y_cortes_con_espera_creciente_y_tope(self) -> None:
        with mock.patch.object(fuentes, "TOPE_ESPERA_TRENDS", 100):
            respuesta, sesion = self._pedir(requests.ConnectionError("corte"), _respuesta(503),
                                            requests.Timeout("lento"), _respuesta(200, "ok"))
        self.assertEqual(respuesta.text, "ok")
        self.assertEqual(len(sesion.pedidos), 4)
        self.assertEqual(self.esperas, [60, 100, 100])

    def test_429_respeta_retry_after(self) -> None:
        respuesta, _ = self._pedir(_respuesta(429, cabeceras={"Retry-After": "90"}), _respuesta(429),
                                   _respuesta(200, "ok"))
        self.assertEqual(respuesta.text, "ok")
        self.assertEqual(self.esperas, [90, 120])

    def test_429_que_sigue_o_que_pide_mas_que_el_tope_es_bloqueo(self) -> None:
        with self.assertRaises(fuentes.BloqueoTrends):
            self._pedir(*[_respuesta(429)] * fuentes.INTENTOS_TRENDS)
        self.assertEqual(self.esperas, [60, 120, 240])
        self.esperas.clear()
        with self.assertRaises(fuentes.BloqueoTrends) as contexto:
            self._pedir(_respuesta(429, cabeceras={"Retry-After": "3600"}))
        self.assertEqual(contexto.exception.espera, 3600)
        self.assertEqual(self.esperas, [])

    def test_429_que_termina_en_corte_es_bloqueo(self) -> None:
        # Lo que pasó en la medición real: tres 429 y Google cerró la conexión.
        with self.assertRaises(fuentes.BloqueoTrends):
            self._pedir(*[_respuesta(429)] * (fuentes.INTENTOS_TRENDS - 1), requests.ConnectionError("cerrada"))

    def test_captcha_es_bloqueo_sin_reintento(self) -> None:
        with self.assertRaises(fuentes.BloqueoTrends):
            self._pedir(_respuesta(200, url="https://www.google.com/sorry/index?continue=x"))
        self.assertEqual(self.esperas, [])

    def _trends(self, bloquear_en: str | None = None) -> tuple[pd.DataFrame, SesionFalsa]:
        """Una corrida de ``googleTrends`` contra Google falso: bloquea el «explore» de ``bloquear_en``."""
        def responder(url: str, params: dict | None) -> requests.Response:
            if url == fuentes.URL_TRENDS_EXPLORE:
                termino = json.loads(params["req"])["comparisonItem"][0]["keyword"]
                if termino == bloquear_en:
                    return _respuesta(429)
                return _respuesta(200, ")]}'\n" + json.dumps({"widgets": [
                    {"id": "TIMESERIES", "token": "t", "request": {"termino": termino}}]}))
            if url == fuentes.URL_TRENDS_SERIE:
                return _respuesta(200, _serieTrends(len(json.loads(params["req"])["termino"])))
            return _respuesta(200, "<html></html>")
        sesion = SesionFalsa(responder)
        with mock.patch.object(fuentes.requests, "Session", lambda: sesion):
            return fuentes.googleTrends(), sesion

    @staticmethod
    def _terminosPedidos(sesion: SesionFalsa) -> list[str]:
        return [json.loads(p["req"])["comparisonItem"][0]["keyword"]
                for url, p in sesion.pedidos if url == fuentes.URL_TRENDS_EXPLORE]

    def test_un_bloqueo_corta_guarda_lo_bajado_y_la_corrida_siguiente_sigue(self) -> None:
        terminos = list(inc.TERMINOS_GT)
        tabla, sesion = self._trends(bloquear_en=terminos[2])
        self.assertEqual(list(tabla.columns), terminos[:2])
        self.assertEqual(self._terminosPedidos(sesion), terminos[:2] + [terminos[2]] * fuentes.INTENTOS_TRENDS)
        self.assertEqual(self.esperas[1], fuentes.PAUSA_WIDGET_TRENDS)
        self.assertIn(fuentes.PAUSA_TRENDS, self.esperas)
        bloqueo = fuentes.CARPETA / "trends" / "bloqueo.txt"
        self.assertGreater(fuentes._pausaTrends(), dt.datetime.now() + dt.timedelta(hours=5))
        # Durante la pausa no se le pide nada a Google.
        tabla, sesion = self._trends()
        self.assertEqual(sesion.pedidos, [])
        self.assertEqual(list(tabla.columns), terminos[:2])
        # Pasada la pausa, se piden sólo los que faltan; al completar se borra la marca.
        bloqueo.write_text("2000-01-01T00:00\tx\ty\n", encoding="utf-8")
        tabla, sesion = self._trends()
        self.assertEqual(self._terminosPedidos(sesion), terminos[2:])
        self.assertEqual(list(tabla.columns), terminos)
        self.assertFalse(bloqueo.exists())
        # Con todo vigente, ni se abre la sesión.
        tabla, sesion = self._trends()
        self.assertEqual(sesion.pedidos, [])
        self.assertEqual(tabla.shape, (2, len(terminos)))

    def test_falla_de_red_corta_sin_pausa_y_sin_pisar_la_copia(self) -> None:
        ruta = fuentes._rutaTrends(inc.TERMINOS_GT[0])
        ruta.parent.mkdir(parents=True)
        ruta.write_text("fecha,x\n2004-01-01,7.0\n", encoding="utf-8")
        os.utime(ruta, (0, 0))  # vencida
        sesion = SesionFalsa(lambda url, params: requests.ConnectionError("sin red"))
        with mock.patch.object(fuentes.requests, "Session", lambda: sesion):
            tabla = fuentes.googleTrends()
        self.assertEqual(len(sesion.pedidos), fuentes.INTENTOS_TRENDS)  # sólo la página de inicio
        self.assertEqual(tabla.iloc[0, 0], 7.0)
        self.assertIsNone(fuentes._pausaTrends())

    def test_sin_copia_propia_usa_la_semilla_versionada(self) -> None:
        with mock.patch.object(fuentes, "SEMILLA_TRENDS", self.semilla):
            tabla = fuentes.googleTrends(refrescar=False)   # CARPETA vacía: la primera corrida en una máquina nueva
        self.assertEqual(sorted(tabla.columns), sorted(inc.TERMINOS_GT))
        self.assertGreaterEqual(tabla.index.max(), pd.Timestamp("2026-10-01"))

    def test_el_aviso_de_bloqueo_no_lleva_rutas(self) -> None:
        import inspect
        self.assertNotIn("trends_manual", inspect.getsource(fuentes._bajarPendientes))


class ArmadoTests(unittest.TestCase):
    def test_historia_congelada(self) -> None:
        historia = fuentes.cargarHistoria()
        self.assertEqual(f"{historia['ipc'].index.max():%Y-%m}", "2016-12")
        self.assertEqual(f"{historia['merval'].index.max():%Y-%m}", "2026-06")
        self.assertEqual(list(historia["gt"].columns), list(inc.TERMINOS_GT))
        self.assertEqual(f"{historia['gt'].index.max():%Y-%m}", "2025-12")

    def test_calcular_con_insumos_sinteticos(self) -> None:
        rng = np.random.default_rng(6)
        dias = pd.bdate_range("2002-11-01", "2003-06-30")
        def paseo(sigma: float) -> pd.Series:
            return pd.Series(np.exp(np.cumsum(rng.normal(0, sigma, len(dias)))) * 100, index=dias)
        meses = pd.date_range("2002-12-01", "2003-06-01", freq="MS")
        historia = {
            "ipc": pd.Series(0.01 + rng.normal(0, 0.003, 30), index=pd.date_range("2001-01-01", periods=30, freq="MS")),
            "merval": pd.Series(1e-4, index=meses),
            "gt": pd.DataFrame({t: rng.uniform(1, 100, len(meses)) for t in inc.TERMINOS_GT}, index=meses),
        }
        epu = pd.DataFrame(np.exp(rng.normal(4, 0.3, (len(meses), 4))), index=meses, columns=list(inc.COLUMNAS_EPU))
        datos = {"embi": paseo(0.02), "a3500": paseo(0.01), "blue": paseo(0.02), "baibar": paseo(0.05),
                 "badlar": paseo(0.05), "vix": paseo(0.03), "merval": None, "msci_merval": None, "ipc": None,
                 "icc": pd.Series(40.0 + rng.normal(0, 2, len(meses)), index=meses),
                 "icg": pd.Series(2.0 + rng.normal(0, 0.2, len(meses)), index=meses), "epu": epu, "gt": None}
        tabla = fuentes.calcular(datos, historia)
        self.assertEqual(list(tabla.columns), [*fuentes.COLUMNAS.values(), *fuentes.COLUMNAS_GT.values()])
        self.assertTrue(tabla["IPC (Z)"].isna().all())  # sin IPC no se inventa
        self.assertTrue(tabla.loc["2003-02":, ["Volatilidad A3500", "Volatilidad Blue", "Brecha (Z)",
                                                "EMBI (Z)", "VIXCLS (Z)", "ICC (Z)", "EPU (Z)", "GT (Z)"]].notna().all().all())

    def test_validar_recupera_la_recta(self) -> None:
        fechas = pd.date_range("2004-01-01", periods=24, freq="MS")
        x = pd.DataFrame({"fecha": fechas, "VIXCLS (Z)": np.linspace(2.5, 3.5, 24)})
        procesadas = pd.DataFrame({"VIXCLS (Z)": 1.0 + 2.0 * x["VIXCLS (Z)"].to_numpy()}, index=fechas)
        resultado = fuentes.validar(x, procesadas).iloc[0]
        self.assertAlmostEqual(resultado["a"], 1.0)
        self.assertAlmostEqual(resultado["b"], 2.0)
        self.assertAlmostEqual(resultado["r2"], 1.0)
        self.assertEqual(resultado["meses"], 24)


if __name__ == "__main__":
    unittest.main()
