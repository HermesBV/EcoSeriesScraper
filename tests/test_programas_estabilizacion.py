"""Programas de Estabilización (IIEP): los 46 programas de Palazzo, Rapetti y Waldman (2025).

El JSON versionado se compara con las tablas 1, 2 y 7 y la nota 10 del artículo; el armado y la carga
(hoja de eventos sin índice, y quitar la hoja anterior) se prueban con una transcripción chica inventada,
con la base en una carpeta temporal.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd
from openpyxl import Workbook

from scrapers import semilla_IIEP_programas_estabilizacion as pe
from tools import semillas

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
CONTEOS_CHICO = {"programas": 3, "paises_programas": 2, "duradera": 2, "transitoria": 1, "fracaso": 0,
                 "cambiaria": 1, "otra": 2}


class ProgramasVersionadosTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.datos = pe.leer_eventos()

    def test_conteos_del_articulo(self) -> None:
        self.assertEqual(self.datos["conteos"], pe.CONTEOS)
        self.assertNotIn("brotes", self.datos)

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

    def test_el_json_versionado_no_tiene_notas_de_trabajo(self) -> None:
        for clave in ("_interno", "notas", "inferidos"):
            self.assertNotIn(clave, self.datos)
        texto = pe.EVENTOS.read_text(encoding="utf-8")
        for marca in ("inferid", "se dedujo", "parece", "_interno", "†", "provisori", "confirmar"):
            self.assertNotIn(marca, texto, marca)
        self.assertEqual(self.datos["nota_meses"], pe.NOTA_MESES)
        self.assertIn("10.1080/13600818.2025.2544259", self.datos["articulo"])

    def test_hoja_publica_sin_marcas(self) -> None:
        tabla = pe.tabla_programas(self.datos)
        self.assertEqual(len(tabla), 46)
        self.assertTrue(tabla["fecha"].is_unique)
        self.assertEqual(list(tabla[tabla["Mes"].eq("1990-08")]["fecha"].dt.day), [1, 2])
        texto = " ".join(map(str, tabla.columns)) + tabla.astype(str).to_string()
        for marca in ("inferid", "parece", "†", "provisori", "confirmar"):
            self.assertNotIn(marca, texto, marca)


class CargaProgramasTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        carpeta = Path(self.tmp.name)
        self.bd = carpeta / "BD.xlsx"
        libro = Workbook()
        libro.active.title = "Otra M"
        libro.active.append(["fecha", "x"])
        libro.active.append([pd.Timestamp("2000-01-01").to_pydatetime(), 1.0])
        vieja = libro.create_sheet(pe.HOJA_ANTERIOR)
        vieja.append(["fecha", "Mes"])
        vieja.append([pd.Timestamp("1985-08-01").to_pydatetime(), "1985-08"])
        libro.save(self.bd)
        destino = carpeta / "semillas" / pe.CODIGO
        destino.mkdir(parents=True)
        (destino / pe.ARCHIVO).write_text(PROGRAMAS_CHICO, encoding="utf-8")
        eventos = carpeta / "programas_estabilizacion.json"
        registro = carpeta / "semillas" / "registro.json"
        registro.write_text(json.dumps([{"codigo": pe.CODIGO_ANTERIOR, "archivo": pe.ARCHIVO, "hoja": "x"},
                                        {"codigo": pe.CODIGO_ANTERIOR, "archivo": "Inflaciones crónicas.xlsx"}]),
                            encoding="utf-8")
        for parche in (mock.patch.object(pe, "CONTEOS", CONTEOS_CHICO), mock.patch.object(pe, "EVENTOS", eventos),
                       mock.patch.object(semillas, "CARPETA", carpeta / "semillas"),
                       mock.patch.object(semillas, "REGISTRO", registro),
                       mock.patch.object(semillas, "ARCHIVO_BD", self.bd)):
            parche.start()
            self.addCleanup(parche.stop)
        pe.escribir(pe.armar(destino / pe.ARCHIVO), eventos)

    def test_carga_la_hoja_quita_la_anterior_y_registra(self) -> None:
        resultado = pe.cargar(paso="Hermes")
        self.assertEqual(resultado["hojas_quitadas"], [pe.HOJA_ANTERIOR])
        hojas = pd.read_excel(self.bd, sheet_name=None)
        self.assertEqual(set(hojas), {"Otra M", pe.HOJA})
        self.assertEqual(list(hojas[pe.HOJA]["Mes"]), ["1985-08", "1990-08", "1990-08"])
        self.assertEqual(len(hojas["Otra M"]), 1)
        claves = {(e["codigo"], e["archivo"]) for e in semillas.leer_registro()}
        self.assertEqual(claves, {(pe.CODIGO, pe.ARCHIVO), (pe.CODIGO_ANTERIOR, "Inflaciones crónicas.xlsx")})
        self.assertEqual(pe.cargar(paso="Hermes")["hojas_quitadas"], [])   # recargar no repite nada

    def test_dos_duraderas_en_un_pais_frenan(self) -> None:
        ruta = Path(self.tmp.name) / "otro.csv"
        ruta.write_text(PROGRAMAS_CHICO.replace("transitoria", "duradera"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "PER tiene 2"):
            pe.armar(ruta, {**CONTEOS_CHICO, "duradera": 3, "transitoria": 0})


if __name__ == "__main__":
    unittest.main()
