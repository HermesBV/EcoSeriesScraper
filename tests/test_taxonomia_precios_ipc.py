"""Tests de las reglas de taxonomía del IPC (``tools/taxonomia/precios_ipc.py``).

Las series se arman a mano con los valores reales del inventario (``Serie`` es la única entrada de
las reglas). Cada caso fija el lugar en el árbol (``cobertura``, ``apertura`` y ``medida`` son los niveles
3, 4 y 5), el nombre y la unidad que completa la regla.
"""

from __future__ import annotations

import re
import unittest

from tools.taxonomia import Clasificacion, Serie, clasificar as clasificar_todo, validar
from tools.taxonomia.precios_ipc import EXCLUIDAS, clasificar

# (campos de la Serie, campos esperados de la Clasificacion)
CASOS = [
    (
        dict(
            fuente="datos.gob.ar",
            id="145.3_INGGBAUAL_DICI_M_33",
            nombre="Índice de Precios al Consumidor. Nivel General. Base diciembre 2016. Valores mensuales",
            variable="ipc_ng_gba_tasa_variacion_mensual",
            descripcion="IPC. Tasa de variación mensual. Nivel General. Gran Buenos Aires. Base dic 2016.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.1 IPC NG",
            columna="145.3_INGGBAUAL_DICI_M_33",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · GBA (var. % mensual)",
            cobertura="GBA",
            apertura="Nivel general",
            medida="",
            unidad="Proporción (1 = 100%)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="145.3_INGNACNAL_DICI_M_15",
            nombre="Índice de Precios al Consumidor. Nivel General. Base diciembre 2016. Valores mensuales",
            variable="ipc_ng_nacional",
            descripcion="IPC. Nivel General Nacional. Base dic 2016. Mensual.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.1 IPC NG",
            columna="145.3_INGNACNAL_DICI_M_15",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general",
            cobertura="Nacional",
            apertura="Nivel general",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="145.3_INGPATIOR_DICI_M_58",
            nombre="Índice de Precios al Consumidor. Nivel General. Base diciembre 2016. Valores mensuales",
            variable="ipc_ng_patagonia_tasa_variacion_acumulada_dic_ano_anterior",
            descripcion="IPC. Tasa de variación acumulada desde diciembre del año anterior. Nivel General. Región Patagónica. Base dic 2016. Mensual acumulados.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.1 IPC NG",
            columna="145.3_INGPATIOR_DICI_M_58",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Patagonia (var. % acumulada)",
            cobertura="Patagonia",
            apertura="Nivel general",
            medida="",
            unidad="Proporción (1 = 100%)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="145.1_IPC_NG_NEANEA_DICI_T_10",
            nombre="Índice de Precios al Consumidor. Nivel General. Base diciembre 2016. Valores trimestrales",
            variable="ipc_ng_nea",
            descripcion="IPC. Nivel General. Región Noreste. Base dic 2016. Trimestral.",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.1.1 IPC NG",
            columna="145.1_IPC_NG_NEANEA_DICI_T_10",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Noreste",
            cobertura="Noreste",
            apertura="Nivel general",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="146.3_IALIMENANA_DICI_M_45",
            nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores mensuales",
            variable="ipc_alimentos_bebidas_no_alcoholicas_pampeana",
            descripcion="IPC. Alimentos y bebidas no alcohólicas. Región pampeana. Base dic 2016. Mensual.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.2 IPC Capitulos",
            columna="146.3_IALIMENANA_DICI_M_45",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Alimentos y bebidas no alcohólicas · Pampeana",
            cobertura="Pampeana",
            apertura="Divisiones",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="146.1_IPC_RESTAUUYO_DICI_T_29",
            nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores trimestrales",
            variable="ipc_restaurantes_hoteles_cuyo",
            descripcion="IPC. Hoteles y restaurantes. Cuyo. Base dic 2016. Trimestral.",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.1.2 IPC Capitulos",
            columna="146.1_IPC_RESTAUUYO_DICI_T_29",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Restaurantes y hoteles · Cuyo",
            cobertura="Cuyo",
            apertura="Divisiones",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="146.3_IVIVIENNAL_DICI_M_52",
            nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores mensuales",
            variable="ipc_vivienda_agua_electricidad_combustibles_nacional",
            descripcion="IPC. Vivienda, agua, electricidad, y otros combustibles. Nacional. Base dic 2016. Mensual.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.2 IPC Capitulos",
            columna="146.3_IVIVIENNAL_DICI_M_52",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Vivienda, agua, electricidad, gas y otros combustibles",
            cobertura="Nacional",
            apertura="Divisiones",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="147.3_ISERVICNIA_DICI_T_23",
            nombre="Índice de Precios al Consumidor. Bienes y Servicios. Base diciembre 2016. Valores mensuales",
            variable="ipc_servicios_patagonia",
            descripcion="IPC. Servicios. Patagonia. Base dic 2016. Mensual.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.3 IPC Bs Ss",
            columna="147.3_ISERVICNIA_DICI_T_23",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Servicios · Patagonia",
            cobertura="Patagonia",
            apertura="Bienes y servicios",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="345.1_PATAGONIA_UAL__56",
            nombre="Incidencia absoluta mensual por región y por capítulo",
            variable="patagonia_vivienda_agua_elect_otros_combustibles_mensual",
            descripcion="Patagonia vivienda agua electricidad otros combustibles mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.4 IPC Incidencia Cap",
            columna="345.1_PATAGONIA_UAL__56",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Vivienda, agua, electricidad, gas y otros combustibles · Patagonia (incidencia)",
            cobertura="Patagonia",
            apertura="Divisiones",
            medida="",
            unidad="Proporción (1 = 100 p. p.)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="345.1_CUYO_OTROSADA__37",
            nombre="Incidencia absoluta mensual por región y por capítulo",
            variable="cuyo_otros_bienes_servicios_acumulada",
            descripcion="Cuyo otros bienes servicios acumulada",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.4 IPC Incidencia Cap",
            columna="345.1_CUYO_OTROSADA__37",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Bienes y servicios varios · Cuyo (incidencia acumulada)",
            cobertura="Cuyo",
            apertura="Divisiones",
            medida="",
            unidad="Proporción (1 = 100 p. p.)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="346.1_NACIONAL_SIOS__18",
            nombre="Incidencia absoluta mensual por bienes y por servicios",
            variable="nacional_servicios",
            descripcion="Indice de incidencia nacional de servicios",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.5 IPC Incidencia Bs Ss",
            columna="346.1_NACIONAL_SIOS__18",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Servicios (incidencia)",
            cobertura="Nacional",
            apertura="Bienes y servicios",
            medida="",
            unidad="Proporción (1 = 100 p. p.)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="148.3_INUCLEOGBA_DICI_M_14",
            nombre="Índice de Precios al Consumidor, por categorías y regiones. Base diciembre de 2016. Valores mensuales",
            variable="ipc_nucleo_gba",
            descripcion="IPC. Núcleo. GBA. Base dic 2016. Mensual.",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.6 IPC Categorias",
            columna="148.3_INUCLEOGBA_DICI_M_14",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Núcleo · GBA",
            cobertura="GBA",
            apertura="Categorías",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="173.1_INUCLEOLEO_DIC-_0_10",
            nombre="IPC Categorías. Tasas de variación mensual. Distribución mensual. Base Dic-2016",
            variable="ipc_nucleo",
            descripcion="IPC núcleo",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.6 IPC Categorias",
            columna="173.1_INUCLEOLEO_DIC-_0_10",
            dataset="IPC Nacional. Tasas de variación mensual por Categorías. Base Dic-2016",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Núcleo (var. % mensual)",
            cobertura="Nacional",
            apertura="Categorías",
            medida="",
            unidad="Proporción (1 = 100%)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="347.1_GBA_IPC_NUADA__24",
            nombre="Incidencia absoluta mensual por región y por categoría",
            variable="gba_ipc_nucleo_acumulada",
            descripcion="Incidencia absoluta acumulada GBA ipc nucleo",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.7 Incidencia Cat",
            columna="347.1_GBA_IPC_NUADA__24",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Núcleo · GBA (incidencia acumulada)",
            cobertura="GBA",
            apertura="Categorías",
            medida="",
            unidad="Proporción (1 = 100 p. p.)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="347.1_NOA_NIVEL_UAL__25",
            nombre="Incidencia absoluta mensual por región y por categoría",
            variable="noa_nivel_general_mensual",
            descripcion="Incidencia absoluta mensual NOA nivel general",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.7 Incidencia Cat",
            columna="347.1_NOA_NIVEL_UAL__25",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Noroeste (incidencia)",
            cobertura="Noroeste",
            apertura="Nivel general",
            medida="",
            unidad="Proporción (1 = 100 p. p.)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="348.1_GBA_ACEITEDIO__35",
            nombre="Precios al consumidor de un conjunto de elementos de la canasta del IPC según regiones.",
            variable="gba_aceite_de_girasol_1_litro_medio",
            descripcion="Precios del consumidor GBA aceite de girasol 1 litro medio",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.8 IPC precios canasta",
            columna="348.1_GBA_ACEITEDIO__35",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="Precio promedio · Aceite de girasol · GBA",
            cobertura="GBA",
            apertura="Precios promedio",
            medida="",
            unidad="Pesos por litro",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="348.1_NEA_DETERG_CC__29",
            nombre="Precios al consumidor de un conjunto de elementos de la canasta del IPC según regiones.",
            variable="nea_detergente_liquido_750_cc",
            descripcion="Precios del consumidor NEA detergente liquido 750 cc",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.1.8 IPC precios canasta",
            columna="348.1_NEA_DETERG_CC__29",
            dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="Precio promedio · Detergente líquido · Noreste",
            cobertura="Noreste",
            apertura="Precios promedio",
            medida="",
            unidad="Pesos por 750 cm³",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="101.1_I2I_2016_M_21",
            nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores mensuales",
            variable="ipc_2016_indumentaria",
            descripcion="IPC-GBA. Indumentaria. Base dic 2016. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.2.1",
            columna="101.1_I2I_2016_M_21",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Prendas de vestir y calzado · GBA",
            cobertura="GBA",
            apertura="Divisiones",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="101.2_I2016_RLES_2016_T_28",
            nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores trimestrales",
            variable="ipc_gba_restauranes_hoteles",
            descripcion="IPC-GBA. Restauranes y hoteles. Base dic 2016. Trimestral",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.2.1",
            columna="101.2_I2016_RLES_2016_T_28",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Restaurantes y hoteles · GBA",
            cobertura="GBA",
            apertura="Divisiones",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="102.1_I2S_ABRI_M_18",
            nombre="Índice de Precios al Consumidor. Bienes y servicios. Base diciembre 2016. Valores mensuales",
            variable="ipc_2016_servicios",
            descripcion="IPC-GBA. Servicios. Base abr 2016. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.2.2",
            columna="102.1_I2S_ABRI_M_18",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Servicios · GBA",
            cobertura="GBA",
            apertura="Bienes y servicios",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="103.1_I2N_2016_M_19",
            nombre="Índice de Precios al Consumidor, por categorías. Base diciembre 2016. Valores mensuales",
            variable="ipc_2016_nivgeneral",
            descripcion="IPC-GBA. Nivel General. Base abr 2016. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.2.3",
            columna="103.1_I2N_2016_M_19",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Nivel general · GBA",
            cobertura="GBA",
            apertura="Nivel general",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="104.1_I2SBCV_2016_M_49",
            nombre="Índice de Precios al Consumidor de GBA, principales aperturas. Base diciembre 2016. Valores mensuales",
            variable="ipc_2016_bienes_servicios_para_conservacion_hogar",
            descripcion="IPC-GBA. Servicios básicos y combustibles para la vivienda. Base abr 2016. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.2.4",
            columna="104.1_I2SBCV_2016_M_49",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Bienes y servicios para la conservación del hogar · GBA",
            cobertura="GBA",
            apertura="Principales aperturas",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="104.2_I2016_AETC_2016_T_42",
            nombre="Índice de Precios al Consumidor de GBA, principales aperturas. Base diciembre 2016. Valores trimestrales",
            variable="ipc_gba_azucar_duces_chocote_goosinas_etc",
            descripcion="IPC-GBA. Azúcar, miel, dulces y cacao. Base dic 2016. Trimestral",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.2.4",
            columna="104.2_I2016_AETC_2016_T_42",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Azúcar, dulces, chocolate, golosinas, etc. · GBA",
            cobertura="GBA",
            apertura="Principales aperturas",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="105.1_I2QPG_2016_M_25",
            nombre="Precios al consumidor de un conjunto de alimentos y bebidas. Base diciembre 2016. Valores mensuales",
            variable="ipc_2016_queso_pate_grass",
            descripcion="IPC-GBA. Precios. Queso pate-grass. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.2.5",
            columna="105.1_I2QPG_2016_M_25",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="CERRADA",
        ),
        dict(
            nombre="Precio promedio · Queso pategrás · GBA",
            cobertura="GBA",
            apertura="Precios promedio",
            medida="",
            unidad="Pesos",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="105.2_I2016_APLE_2016_T_28",
            nombre="Precios al consumidor de un conjunto de alimentos y bebidas. Base diciembre 2016. Valores trimestrales",
            variable="ipc_gba_arroz_blanco_simple",
            descripcion="IPC-GBA. Arroz blanco simple. Base dic 2016. Trimestral",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.2.5",
            columna="105.2_I2016_APLE_2016_T_28",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.",
            estado="VIGENTE",
        ),
        dict(
            nombre="Precio promedio · Arroz blanco simple · GBA",
            cobertura="GBA",
            apertura="Precios promedio",
            medida="",
            unidad="Pesos por kg",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="98.3_INBSV_2013_0_30",
            nombre="Índice de Precios al Consumidor, por capítulos. Base 2013.",
            variable="ipc_nu_bienes_servicios_varios",
            descripcion="Índice de Precios al Consumidor. Servicios varios. Base 10/2013 - 9/2014. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.15.1",
            columna="98.3_INBSV_2013_0_30",
            dataset="Índice de Precios al Consumidor Nacional Urbano (IPC-NU). Base 10/2013 - 9/2014. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Otros bienes y servicios",
            cobertura="Series históricas",
            apertura="Nacional urbano base oct-2013 a sep-2014",
            medida="Capítulos",
            unidad="Índice oct-2013 a sep-2014=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="124.3_AMGPS_OCTU_0_33",
            nombre="Índice de Precios al Consumidor Nacional Urbano, principales aperturas. Datos mensuales (Base Octubre13 Septiembre14)",
            variable="atencion_medica_gastos_para_salud",
            descripcion="Atención médica y gastos para la salud índice mensual urbano",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.15.2",
            columna="124.3_AMGPS_OCTU_0_33",
            dataset="Índice de Precios al Consumidor Nacional Urbano (IPC-NU). Base 10/2013 - 9/2014. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Atención médica y gastos para la salud",
            cobertura="Series históricas",
            apertura="Nacional urbano base oct-2013 a sep-2014",
            medida="Capítulos",
            unidad="Índice oct-2013 a sep-2014=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="124.2_CV_OCTU_0_12",
            nombre="Índice de Precios al Consumidor Nacional Urbano, principales aperturas. Datos trimestrales (Base Octubre13 Septiembre14)",
            variable="carne_vacuna",
            descripcion="Carne vacuna índice trimestral urbano",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.15.2",
            columna="124.2_CV_OCTU_0_12",
            dataset="Índice de Precios al Consumidor Nacional Urbano (IPC-NU). Base 10/2013 - 9/2014. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Carne vacuna",
            cobertura="Series históricas",
            apertura="Nacional urbano base oct-2013 a sep-2014",
            medida="Principales aperturas",
            unidad="Índice oct-2013 a sep-2014=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="96.3_IBSV_2008_M_23",
            nombre="Índice de Precios al Consumidor GBA. Bienes y servicios. Base 2008. Valores mensuales",
            variable="ipc_bienes_servicios_md",
            descripcion="IPC Servicios/Bienes. Variación % mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.16.1",
            columna="96.3_IBSV_2008_M_23",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base abril 2008. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Precio relativo servicios/bienes · GBA (var. % mensual)",
            cobertura="Series históricas",
            apertura="GBA base abr-2008",
            medida="Bienes y servicios",
            unidad="%",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="96.1_IS_2008_A_13",
            nombre="Índice de Precios al Consumidor GBA. Bienes y servicios. Base 2008. Valores anuales",
            variable="ipc_servicios",
            descripcion="IPC Servicios Base Abril 2008. Anual",
            unidad="",
            frecuencia="A",
            archivo="precios.xlsx",
            hoja="4.16.1",
            columna="96.1_IS_2008_A_13",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base abril 2008. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Servicios · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2008",
            medida="Bienes y servicios",
            unidad="Índice abr-2008=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="97.1_IV_2008_T_12",
            nombre="Índice de Precios al Consumidor, por capítulos. Base 2008. Valores trimestrales",
            variable="ipc_vivienda",
            descripcion="IPC Vivienda. Base Abril 2008. Trimestral",
            unidad="",
            frecuencia="T",
            archivo="precios.xlsx",
            hoja="4.16.2",
            columna="97.1_IV_2008_T_12",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base abril 2008. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Vivienda y servicios básicos · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2008",
            medida="Capítulos",
            unidad="Índice abr-2008=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="99.3_PRRIR_2008_0_37",
            nombre="Índice de Precios al Consumidor GBA, por grupos. Datos mensuales. Base abril 2008.",
            variable="precios_relativos_regulados_ipc_resto",
            descripcion="Índice de precios al consumidor precios relativos regulados/ipc resto. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.16.3",
            columna="99.3_PRRIR_2008_0_37",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base abril 2008. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Precio relativo regulados/resto · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2008",
            medida="Categorías",
            unidad="Cociente entre índices (×100)",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="99.1_IR_2008_0_9",
            nombre="Índice de Precios al Consumidor GBA, por grupos. Datos anuales. Base abril 2008.",
            variable="ipc_resto",
            descripcion="Índice de precios al consumidor IPC resto. Anual",
            unidad="",
            frecuencia="A",
            archivo="precios.xlsx",
            hoja="4.16.3",
            columna="99.1_IR_2008_0_9",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base abril 2008. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Resto · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2008",
            medida="Categorías",
            unidad="Índice abr-2008=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="123.1_OBSV_ABRI_0_29",
            nombre="Índice de precios al consumidor GBA, principales aperturas. Base abril 2008",
            variable="otros_bienes_servicios_varios",
            descripcion="Otros bienes y servicios varios índice mensual base 2008",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.16.4",
            columna="123.1_OBSV_ABRI_0_29",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base abril 2008. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Otros bienes y servicios · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2008",
            medida="Capítulos",
            unidad="Índice abr-2008=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="100.3_I2BSV_2003_M_32",
            nombre="Índice de Precios al Consumidor. Bienes y servicios. Base 2003. Valores mensuales",
            variable="ipc_2003_bienes_servicios_varios",
            descripcion="IPC Bienes y servicios varios. Base 2003. Mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.17",
            columna="100.3_I2BSV_2003_M_32",
            dataset="Índice de Precios al Consumidor (IPC) Nacional. Por capítulos. Base 2003. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Bienes y servicios varios",
            cobertura="Series históricas",
            apertura="Nacional base 2003",
            medida="Capítulos",
            unidad="Índice 2003=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="122.1_AB_1999_0_17",
            nombre="Índice de precios al consumidor GBA, principales aperturas. Base 1999. Datos anuales",
            variable="alimentos_bebidas",
            descripcion="Alimentos y bebidas índice anual",
            unidad="",
            frecuencia="A",
            archivo="precios.xlsx",
            hoja="4.18",
            columna="122.1_AB_1999_0_17",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA), por principales aperturas. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Alimentos y bebidas · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1999",
            medida="Capítulos",
            unidad="Índice 1999=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="122.2_QD_1999_0_12",
            nombre="Índice de precios al consumidor GBA, principales aperturas. Base 1999. Datos trimestrales",
            variable="quesos_duros",
            descripcion="Quesos duros índice mensual",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.18",
            columna="122.2_QD_1999_0_12",
            dataset="Índice de Precios al Consumidor GBA (IPC-GBA), por principales aperturas. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Quesos duros · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1999",
            medida="Principales aperturas",
            unidad="Índice 1999=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="176.1_MLES_ACIOS_I_1988_0_24",
            nombre="Índice de Precios al Consumidor GBA - Base 1988",
            variable="muebles_accesorios_40101",
            descripcion="Muebles y accesorios_40101",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.20",
            columna="176.1_MLES_ACIOS_I_1988_0_24",
            dataset="Índice de Precios al Consumidor GBA - Base 1988. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Muebles y accesorios, subgrupo · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1988",
            medida="Principales aperturas de otros capítulos",
            unidad="Índice 1988=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="176.1_SDLUD_1988_0_5",
            nombre="Índice de Precios al Consumidor GBA - Base 1988",
            variable="salud",
            descripcion="SALUD",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.20",
            columna="176.1_SDLUD_1988_0_5",
            dataset="Índice de Precios al Consumidor GBA - Base 1988. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Salud · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1988",
            medida="Capítulos",
            unidad="Índice 1988=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="176.1_TCOACO_1988_0_6",
            nombre="Índice de Precios al Consumidor GBA - Base 1988",
            variable="tabaco",
            descripcion="Bienes Y Servicios Varios",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.20",
            columna="176.1_TCOACO_1988_0_6",
            dataset="Índice de Precios al Consumidor GBA - Base 1988. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Tabaco · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1988",
            medida="Principales aperturas de otros capítulos",
            unidad="Índice 1988=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="177.1_CADOADO_O_1974_0_13",
            nombre="Índice de Precios al Consumidor GBA - Base 1974",
            variable="calzado_20203",
            descripcion="Calzado 20203",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.21",
            columna="177.1_CADOADO_O_1974_0_13",
            dataset="Índice de Precios al Consumidor GBA - Base 1974. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Calzado para mujer · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1974",
            medida="Principales aperturas",
            unidad="Índice 1974=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="177.1_BES_SERIOS_1974_0_23",
            nombre="Índice de Precios al Consumidor GBA - Base 1974",
            variable="bienes_servicios_varios_406",
            descripcion="Bienes y servicios varios 406",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.21",
            columna="177.1_BES_SERIOS_1974_0_23",
            dataset="Índice de Precios al Consumidor GBA - Base 1974. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Bienes y servicios varios del hogar · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1974",
            medida="Principales aperturas",
            unidad="Índice 1974=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="178.1_ACION_MLUD_0_0_21",
            nombre="Índice de Precios al Consumidor histórico",
            variable="atencion_medica_salud",
            descripcion="Atención médica y salud",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.22",
            columna="178.1_ACION_MLUD_0_0_21",
            dataset="Índice de Precios al Consumidor histórico. SERIE DISCONTINUADA",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Atención médica y gastos para la salud · GBA",
            cobertura="Series históricas",
            apertura="GBA base 1999",
            medida="Capítulos",
            unidad="Índice 1999=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="193.1_COMUNICACINES_JULI_0_14",
            nombre="Índice de Precios al Consumidor de la Ciudad de Buenos Aires. Nivel general y principales aperturas. Base Julio 2011 - Junio 2012 = 100",
            variable="comunicaciones",
            descripcion="Nivel de precios de comunicaciones",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.23",
            columna="193.1_COMUNICACINES_JULI_0_14",
            dataset="Índice de Precios al Consumidor de la Ciudad de Buenos Aires.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Comunicación · Ciudad Autónoma de Buenos Aires",
            cobertura="Series históricas",
            apertura="Ciudad Autónoma de Buenos Aires base jul-2011 a jun-2012",
            medida="",
            unidad="Índice jul-2011 a jun-2012=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="194.1_PROPIEDADEDAD_2014_0_42",
            nombre="Índice de Precios al Consumidor de la provincia de Córdoba. Nivel general y principales aperturas. Base 2014 = 100",
            variable="propiedades_combustibles_agua_electricidad",
            descripcion="Nivel de precios de propiedades combustibles agua electricidad",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.24",
            columna="194.1_PROPIEDADEDAD_2014_0_42",
            dataset="Índice de Precios al Consumidor de la Provincia de Córdoba. Base 2014 = 100",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Propiedades, combustibles, agua y electricidad · Córdoba",
            cobertura="Provincias",
            apertura="Córdoba",
            medida="",
            unidad="Índice 2014=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="195.1_OTROS_BIENIOS_0_0_29",
            nombre="Índice de Precios al Consumidor de Mendoza. Nivel general y principales aperturas. Base 2010 = 100",
            variable="otros_bienes_servicios_varios",
            descripcion="Nivel de precios de otros bienes servicios varios",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.25",
            columna="195.1_OTROS_BIENIOS_0_0_29",
            dataset="Índice de Precios al Consumidor de la Provincia de Mendoza. Base 2010 = 100",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Otros bienes y servicios varios · Mendoza",
            cobertura="Provincias",
            apertura="Mendoza",
            medida="",
            unidad="Índice 2010=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="196.1_NIVEL_GENERAL_2014_0_13",
            nombre="Índice de Precios al Consumidor de Neuquén. Nivel general. Base Enero 2007 = 100",
            variable="nivel_general",
            descripcion="Nivel de precios del nivel general",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.26",
            columna="196.1_NIVEL_GENERAL_2014_0_13",
            dataset="Índice de Precios al Consumidor de la Provincia de Neuquén. Base Enero 2007 = 100",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Neuquén",
            cobertura="Provincias",
            apertura="Neuquén",
            medida="",
            unidad="Índice ene-2007=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="197.1_VIVIENDA_SCOS_2014_0_26",
            nombre="Índice de Precios al Consumidor de San Luis. Nivel general y principales aperturas. Base 2003 = 100",
            variable="vivienda_servicios_basicos",
            descripcion="Nivel de precios de vivienda servicios basicos",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.27",
            columna="197.1_VIVIENDA_SCOS_2014_0_26",
            dataset="Índice de Precios al Consumidor de la Provincia de San Luis. Base 2003 = 100",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Vivienda y servicios básicos · San Luis",
            cobertura="Provincias",
            apertura="San Luis",
            medida="",
            unidad="Índice 2003=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="198.1_OTROSROS_2014_0_5",
            nombre="Índice de Precios al Consumidor de Santa Fe. Nivel general y principales aperturas. Base 2014 = 100",
            variable="otros",
            descripcion="Nivel de precio otros",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.28",
            columna="198.1_OTROSROS_2014_0_5",
            dataset="Índice de Precios al Consumidor de la Provincia de Santa Fe. Base 2014 = 100",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Otros bienes y servicios · Santa Fe",
            cobertura="Provincias",
            apertura="Santa Fe",
            medida="",
            unidad="Índice 2014=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="199.1_NIVEL_GENERAL_2014_0_13",
            nombre="Índice de Precios al Consumidor de Tucumán. Nivel general. Base 2004 = 100",
            variable="nivel_general",
            descripcion="Nivel de precio nivel general",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.29",
            columna="199.1_NIVEL_GENERAL_2014_0_13",
            dataset="Índice de Precios al Consumidor de la Provincia de Tucumán.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Tucumán",
            cobertura="Provincias",
            apertura="Tucumán",
            medida="",
            unidad="Índice dic-2017=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="464.1_IPC_CHACO_NG_0_0_22_93",
            nombre="Índice de Precios al Consumidor del Gran Resistencia Chaco. Serie histórica. Nivel General.",
            variable="ipc_chaco_historico_ng",
            descripcion="Nivel General de Precios",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.35 Chaco serie histórica",
            columna="464.1_IPC_CHACO_NG_0_0_22_93",
            dataset="Índice de Precios al Consumidor del Gran Resistencia Chaco",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Chaco (Gran Resistencia)",
            cobertura="Provincias",
            apertura="Chaco (Gran Resistencia)",
            medida="",
            unidad="Índice sep-2010=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="199.2_NIVEL_GENERAL_DICI_0_13_51",
            nombre="Índice de Precios al Consumidor de Tucumán. Nivel general. Base Diciembre 2017 = 100",
            variable="nivel_general",
            descripcion="Nivel de precio nivel general",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.36 Tucumán",
            columna="199.2_NIVEL_GENERAL_DICI_0_13_51",
            dataset="Índice de Precios al Consumidor de la Provincia de Tucumán.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Tucumán",
            cobertura="Provincias",
            apertura="Tucumán",
            medida="",
            unidad="Índice dic-2017=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="193.2_SEGUROS_SEROS_2021_0_29_0",
            nombre="Índice de Precios al Consumidor de la Ciudad de Buenos Aires. Nivel general y principales aperturas. Base 2021 = 100",
            variable="seguros_servicios_financieros",
            descripcion="Nivel de precios de bienes seguros y servicios financieros",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.37 CABA",
            columna="193.2_SEGUROS_SEROS_2021_0_29_0",
            dataset="Índice de Precios al Consumidor de la Ciudad de Buenos Aires.",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Seguros y servicios financieros · Ciudad Autónoma de Buenos Aires",
            cobertura="Provincias",
            apertura="Ciudad Autónoma de Buenos Aires",
            medida="",
            unidad="Índice 2021=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="464.2_IPC_CHACO_NZA_0_0_19_12",
            nombre="Índice de Precios al Consumidor del Gran Resistencia Chaco. Nivel general y divisiones.",
            variable="ipc_chaco_ensenanza",
            descripcion="Ensenanza",
            unidad="",
            frecuencia="M",
            archivo="precios.xlsx",
            hoja="4.38 Chaco",
            columna="464.2_IPC_CHACO_NZA_0_0_19_12",
            dataset="Índice de Precios al Consumidor del Gran Resistencia Chaco",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Enseñanza · Chaco (Gran Resistencia)",
            cobertura="Provincias",
            apertura="Chaco (Gran Resistencia)",
            medida="",
            unidad="Índice sep-2010=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="356.2_NIVEL_GENENAL__44",
            nombre="Costo de vida en la Capital Federal. Base 1960. Valores trimestrales desde 1974",
            variable="nivel_general_corregido_variacion_estacional",
            descripcion="Costo de vida: nivel general corregido variacion estacional",
            unidad="",
            frecuencia="T",
            archivo="empleo_ingresos.xlsx",
            hoja="CostoNivelVida60-75",
            columna="356.2_NIVEL_GENENAL__44",
            dataset="Costo del Nivel de Vida en la Capital Federal.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Nivel general · Capital Federal (desestacionalizado)",
            cobertura="Series históricas",
            apertura="Costo de vida Capital Federal base 1960",
            medida="Nivel general",
            unidad="Índice 1960=100",
        ),
    ),
    (
        dict(
            fuente="datos.gob.ar",
            id="356.1_MENAJEAJE__6",
            nombre="Costo de vida en la Capital Federal. Valores anuales. Base 1960",
            variable="menaje",
            descripcion="Costo de vida: menaje",
            unidad="",
            frecuencia="A",
            archivo="empleo_ingresos.xlsx",
            hoja="CostoNivelVida60-75",
            columna="356.1_MENAJEAJE__6",
            dataset="Costo del Nivel de Vida en la Capital Federal.",
            estado="CERRADA",
        ),
        dict(
            nombre="IPC · Menaje · Capital Federal",
            cobertura="Series históricas",
            apertura="Costo de vida Capital Federal base 1960",
            medida="Capítulos",
            unidad="Índice 1960=100",
        ),
    ),
    (
        dict(
            fuente="fred-cpiaucsl",
            id="CPIAUCSL",
            nombre="CPIAUCSL",
            variable="consumer-price-index-all-urban-consumers-all-items",
            descripcion="Consumer Price Index for All Urban Consumers: All Items in U.S. City Average (CPIAUCSL). Seasonally Adjusted.",
            unidad="Índice 1982-1984=100",
            frecuencia="M",
            archivo="CPIAUCSL.csv",
            hoja="CPIAUCSL",
            columna="CPIAUCSL",
            dataset="Consumer Price Index for All Urban Consumers: All Items in U.S. City Average (CPIAUCSL)",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general · Estados Unidos (desestacionalizado)",
            cobertura="Estados Unidos",
            apertura="",
            medida="",
            unidad="",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="indices-ipc-cobertura-nacional|region-cuyo-estacional",
            nombre="Región Cuyo - Estacional",
            variable="region-cuyo-estacional",
            descripcion="Índice de precios al consumidor con cobertura nacional. Resultados por región",
            unidad="índice",
            frecuencia="M",
            archivo="latest.xls",
            hoja="Índices IPC Cobertura Nacional",
            columna="Región Cuyo - Estacional",
            dataset="Índice de precios al consumidor con cobertura nacional. Resultados por región",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Estacionales · Cuyo",
            cobertura="Cuyo",
            apertura="Categorías",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="variacion-mensual-ipc-nacional|total-nacional-nivel-general",
            nombre="Total nacional - Nivel general",
            variable="total-nacional-nivel-general",
            descripcion="Índice de precios al consumidor con cobertura nacional. Resultados por región",
            unidad="%",
            frecuencia="M",
            archivo="latest.xls",
            hoja="Variación mensual IPC Nacional",
            columna="Total nacional - Nivel general",
            dataset="Índice de precios al consumidor con cobertura nacional. Resultados por región",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Nivel general (var. % mensual)",
            cobertura="Nacional",
            apertura="Nivel general",
            medida="",
            unidad="%",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="var-interanual-ipc-nacional|region-gba-vivienda-agua-electricidad-gas-y-otros-combustibles",
            nombre="Región GBA - Vivienda, agua, electricidad, gas y otros combustibles",
            variable="region-gba-vivienda-agua-electricidad-gas-y-otros-combustibles",
            descripcion="Índice de precios al consumidor con cobertura nacional. Resultados por región",
            unidad="%",
            frecuencia="M",
            archivo="latest.xls",
            hoja="Var. interanual IPC Nacional",
            columna="Región GBA - Vivienda, agua, electricidad, gas y otros combustibles",
            dataset="Índice de precios al consumidor con cobertura nacional. Resultados por región",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Vivienda, agua, electricidad, gas y otros combustibles · GBA (var. % interanual)",
            cobertura="GBA",
            apertura="Divisiones",
            medida="",
            unidad="%",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="ipc-gba-base-dic-2016|bienes-y-servicios-para-la-conservacion-del-hogar",
            nombre="bienes y servicios para la conservación del hogar",
            variable="bienes-y-servicios-para-la-conservacion-del-hogar",
            descripcion="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            unidad="índice",
            frecuencia="M",
            archivo="latest.xls",
            hoja="IPC GBA Base dic 2016",
            columna="bienes y servicios para la conservación del hogar",
            dataset="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Bienes y servicios para la conservación del hogar · GBA",
            cobertura="GBA",
            apertura="Principales aperturas",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="ipc-gba-base-dic-2016|comunicaciones",
            nombre="Comunicaciones",
            variable="comunicaciones",
            descripcion="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            unidad="índice",
            frecuencia="M",
            archivo="latest.xls",
            hoja="IPC GBA Base dic 2016",
            columna="Comunicaciones",
            dataset="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Comunicación · GBA",
            cobertura="GBA",
            apertura="Divisiones",
            medida="",
            unidad="Índice dic-2016=100",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="ipc-gba-abril-2016-mayo-2017|equipos-conexiones-y-servicios-de-audio-television-y-computacion",
            nombre="Equipos, conexiones, y servicios de audio, televisión y computación",
            variable="equipos-conexiones-y-servicios-de-audio-television-y-computacion",
            descripcion="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            unidad="índice",
            frecuencia="M",
            archivo="latest.xls",
            hoja="IPC GBA Abril 2016-Mayo 2017",
            columna="Equipos, conexiones, y servicios de audio, televisión y computación",
            dataset="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Equipos, conexiones y servicios de audio, televisión y computación · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2016",
            medida="Principales aperturas",
            unidad="Índice abr-2016=100",
        ),
    ),
    (
        dict(
            fuente="indec-ipc",
            id="ipc-gba-abril-2016-mayo-2017|alimentos-y-bebidas",
            nombre="Alimentos y Bebidas",
            variable="alimentos-y-bebidas",
            descripcion="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            unidad="índice",
            frecuencia="M",
            archivo="latest.xls",
            hoja="IPC GBA Abril 2016-Mayo 2017",
            columna="Alimentos y Bebidas",
            dataset="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
            estado="VIGENTE",
        ),
        dict(
            nombre="IPC · Alimentos y bebidas · GBA",
            cobertura="Series históricas",
            apertura="GBA base abr-2016",
            medida="Capítulos",
            unidad="Índice abr-2016=100",
        ),
    ),

]


def serie(**campos) -> Serie:
    return Serie(**campos)


def esperada(**campos) -> Clasificacion:
    return Clasificacion(tema="Precios", indicador="IPC", **campos)


class ClasificacionIPCTest(unittest.TestCase):
    def test_casos_representativos(self) -> None:
        self.assertGreaterEqual(len(CASOS), 25)
        for campos, esperado in CASOS:
            with self.subTest(hoja=campos["hoja"], variable=campos["variable"], frecuencia=campos["frecuencia"]):
                self.assertEqual(clasificar(serie(**campos)), esperada(**esperado))

    def test_cubre_cada_hoja_del_alcance(self) -> None:
        hojas = {(c["fuente"], c["archivo"], c["hoja"]) for c, _ in CASOS}
        precios = {h for f, a, h in hojas if f == "datos.gob.ar" and a == "precios.xlsx"}
        esperadas = {
            "4.1.1 IPC NG", "4.1.2 IPC Capitulos", "4.1.3 IPC Bs Ss", "4.1.4 IPC Incidencia Cap",
            "4.1.5 IPC Incidencia Bs Ss", "4.1.6 IPC Categorias", "4.1.7 Incidencia Cat",
            "4.1.8 IPC precios canasta", "4.2.1", "4.2.2", "4.2.3", "4.2.4", "4.2.5", "4.15.1", "4.15.2",
            "4.16.1", "4.16.2", "4.16.3", "4.16.4", "4.17", "4.18", "4.20", "4.21", "4.22", "4.23", "4.24",
            "4.25", "4.26", "4.27", "4.28", "4.29", "4.35 Chaco serie histórica", "4.36 Tucumán",
            "4.37 CABA", "4.38 Chaco",
        }
        self.assertEqual(precios, esperadas)
        self.assertIn(("fred-cpiaucsl", "CPIAUCSL.csv", "CPIAUCSL"), hojas)
        self.assertIn(("datos.gob.ar", "empleo_ingresos.xlsx", "CostoNivelVida60-75"), hojas)
        indec = {h for f, a, h in hojas if f == "indec-ipc"}
        self.assertEqual(len(indec), 5)

    def test_toda_clasificacion_es_valida(self) -> None:
        for campos, _ in CASOS:
            entrada = serie(**campos)
            validar(clasificar(entrada), entrada)

    def test_el_despacho_general_llega_a_estas_reglas(self) -> None:
        campos, esperado = CASOS[0]
        self.assertEqual(clasificar_todo(serie(**campos)), esperada(**esperado))

    def test_es_determinista(self) -> None:
        for campos, _ in CASOS:
            entrada = serie(**campos)
            self.assertEqual(clasificar(entrada), clasificar(entrada))

    def test_no_depende_de_lo_que_la_taxonomia_reescribe(self) -> None:
        # Serie no trae Nombre serie ni la clasificación previa: dos pasadas dan lo mismo y los
        # campos que la regla sí lee (variable, hoja, nombre de la fuente) son los de la fuente.
        for campos, esperado in CASOS:
            primera = clasificar(serie(**campos))
            segunda = clasificar(serie(**dict(campos)))
            self.assertEqual(primera, segunda)
            self.assertEqual(primera, esperada(**esperado))

    def test_series_fuera_de_alcance_devuelven_none(self) -> None:
        base = dict(id="x", nombre="x", variable="x", descripcion="", unidad="", frecuencia="M",
                    archivo="", hoja="", columna="x", dataset="", estado="VIGENTE")
        fuera = [
            dict(fuente="bcra-mc-bc", archivo="anexo.xlsx", hoja="Mercado de Cambios"),
            dict(fuente="datos.gob.ar", archivo="precios.xlsx", hoja="4.9.3"),
            dict(fuente="datos.gob.ar", archivo="precios.xlsx", hoja="4.19"),
            dict(fuente="datos.gob.ar", archivo="empleo_ingresos.xlsx", hoja="Otra hoja"),
            dict(fuente="datos.gob.ar", archivo="otro.xlsx", hoja="4.1.1 IPC NG"),
            dict(fuente="indec-ipc", archivo="latest.xls", hoja="Otra hoja"),
            dict(fuente="indec-ipc-otro", archivo="latest.xls", hoja="IPC GBA Base dic 2016"),
        ]
        for extra in fuera:
            with self.subTest(**extra):
                self.assertIsNone(clasificar(Serie(**{**base, **extra})))

    def test_misma_cosa_mismo_nombre_y_mismo_lugar_entre_cuadros(self) -> None:
        # La división Salud de la región GBA llega por cuatro cuadros distintos (cuadros 4.1.2 y 4.2.1 de
        # datos.gob.ar y dos hojas del libro del INDEC; el 4.2.4 trae ahí otra división y está excluido): mismo grupo y mismo nombre.
        salud_gba = [
            Serie(fuente="datos.gob.ar", id="146.3_ISALUDGBA_DICI_M_13", variable="ipc_salud_gba",
                  nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores mensuales",
                  descripcion="IPC. Salud. GBA. Base dic 2016. Mensual.", unidad="", frecuencia="M",
                  archivo="precios.xlsx", hoja="4.1.2 IPC Capitulos", columna="146.3_ISALUDGBA_DICI_M_13",
                  dataset="Índice de Precios al Consumidor Nacional (IPC). Base diciembre 2016.", estado="VIGENTE"),
            Serie(fuente="datos.gob.ar", id="101.1_I2AMS_2016_M_30", variable="ipc_2016_atencion_medica_salud",
                  nombre="Índice de Precios al Consumidor, por capítulos. Base diciembre 2016. Valores mensuales",
                  descripcion="IPC-GBA. Atención médica y salud. Base dic 2016. Mensual", unidad="", frecuencia="M",
                  archivo="precios.xlsx", hoja="4.2.1", columna="101.1_I2AMS_2016_M_30",
                  dataset="Índice de Precios al Consumidor GBA (IPC-GBA). Base diciembre 2016.", estado="CERRADA"),
            Serie(fuente="indec-ipc", id="indices-ipc-cobertura-nacional|region-gba-salud", variable="region-gba-salud",
                  nombre="Región GBA - Salud",
                  descripcion="Índice de precios al consumidor con cobertura nacional. Resultados por región",
                  unidad="índice", frecuencia="M", archivo="latest.xls", hoja="Índices IPC Cobertura Nacional",
                  columna="Región GBA - Salud",
                  dataset="Índice de precios al consumidor con cobertura nacional. Resultados por región",
                  estado="VIGENTE"),
            Serie(fuente="indec-ipc", id="ipc-gba-base-dic-2016|salud", variable="salud", nombre="Salud",
                  descripcion="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
                  unidad="índice", frecuencia="M", archivo="latest.xls", hoja="IPC GBA Base dic 2016",
                  columna="Salud",
                  dataset="Índice de precios al consumidor. Resultados correspondientes al Gran Buenos Aires",
                  estado="VIGENTE"),
        ]
        resultados = {(c.nombre, c.cobertura, c.apertura, c.medida) for c in map(clasificar, salud_gba)}
        self.assertEqual(resultados, {("IPC · Salud · GBA", "GBA", "Divisiones", "")})

    def test_los_nombres_no_llevan_base_frecuencia_ni_institucion(self) -> None:
        for _, esperado in CASOS:
            nombre = esperado["nombre"]
            sin_medida = re.sub(r"\((?:var\.|incidencia|desestacionalizado)[^)]*\)", "", nombre)
            with self.subTest(nombre=nombre):
                self.assertNotRegex(nombre, r"(?i)\bbase\s+(?:de\s+)?(?:19|20)\d{2}")
                self.assertNotRegex(sin_medida, r"(?i)\b(?:mensual|trimestral|anual|INDEC|BCRA|FRED)\b")
                self.assertNotIn("_", nombre)

    def test_las_bases_viejas_no_se_cuelan_en_los_nombres(self) -> None:
        for _, esperado in CASOS:
            if esperado["cobertura"] == "Series históricas":
                self.assertNotRegex(esperado["nombre"], r"\b(?:19|20)\d{2}\b")


# --- Cuadro 4.2.4: columnas que empalman dos conceptos --------------------------------------------------
PUBLICADAS_424 = {
        "104.1_I2AB_2016_M_38",
        "104.1_I2ACH_2016_M_17",
        "104.1_I2AG_2016_M_31",
        "104.1_I2AMDC_2016_M_42",
        "104.1_I2CLL_2016_M_29",
        "104.1_I2CTY_2016_M_28",
        "104.1_I2C_2016_M_25",
        "104.1_I2F_2016_M_15",
        "104.1_I2NG_2016_M_20",
        "104.1_I2PLH_2016_M_37",
        "104.1_I2PPCP_2016_M_20",
        "104.1_I2V_2016_M_36",
        "104.2_I2016_ACAS_2016_T_38",
        "104.2_I2016_AECA_2016_T_31",
        "104.2_I2016_AETC_2016_T_42",
        "104.2_I2016_ATOS_2016_T_17",
        "104.2_I2016_BCAS_2016_T_29",
        "104.2_I2016_CCAO_2016_T_28",
        "104.2_I2016_CDOS_2016_T_25",
        "104.2_I2016_EVOS_2016_T_37",
        "104.2_I2016_FTAS_2016_T_15",
        "104.2_I2016_NERA_2016_T_20",
        "104.2_I2016_PAES_2016_T_20",
        "104.2_I2016_VRES_2016_T_36",
    }
EXCLUIDAS_424_M = {
        "104.1_I2ABCFH_2016_M_30",
        "104.1_I2AMGS_2016_M_33",
        "104.1_I2AV_2016_M_32",
        "104.1_I2AV_2016_M_41",
        "104.1_I2BAT_2016_M_34",
        "104.1_I2BA_2016_M_15",
        "104.1_I2BA_2016_M_27",
        "104.1_I2C_2016_M_42",
        "104.1_I2EH_2016_M_19",
        "104.1_I2EMH_2016_M_55",
        "104.1_I2FMV_2016_M_24",
        "104.1_I2I_2016_M_34",
        "104.1_I2MH_2016_M_29",
        "104.1_I2PMAT_2016_M_27",
        "104.1_I2PUL_2016_M_50",
        "104.1_I2RE_2016_M_25",
        "104.1_I2RGCV_2016_M_14",
        "104.1_I2RI_2016_M_53",
        "104.1_I2R_2016_M_15",
        "104.1_I2SBCV_2016_M_49",
        "104.1_I2SH_2016_M_26",
        "104.1_I2SS_2016_M_60",
        "104.1_I2TC_2016_M_60",
        "104.1_I2TPP_2016_M_29",
        "104.1_I2T_2016_M_18",
        "104.1_I2VSB_2016_M_43",
    }
EXCLUIDAS_424_T = {
        "104.2_I2016_ANDA_2016_T_25",
        "104.2_I2016_AUOS_2016_T_29",
        "104.2_I2016_BACO_2016_T_34",
        "104.2_I2016_BCAS_2016_T_27",
        "104.2_I2016_BGAR_2016_T_49",
        "104.2_I2016_BIOS_2016_T_32",
        "104.2_I2016_CADO_2016_T_15",
        "104.2_I2016_CONA_2016_T_24",
        "104.2_I2016_EBES_2016_T_43",
        "104.2_I2016_EGAR_2016_T_41",
        "104.2_I2016_EINF_2016_T_60",
        "104.2_I2016_EION_2016_T_18",
        "104.2_I2016_FONA_2016_T_50",
        "104.2_I2016_IION_2016_T_33",
        "104.2_I2016_MNDA_2016_T_42",
        "104.2_I2016_PADO_2016_T_30",
        "104.2_I2016_PLES_2016_T_34",
        "104.2_I2016_PLUD_2016_T_55",
        "104.2_I2016_PRIA_2016_T_60",
        "104.2_I2016_RLES_2016_T_29",
        "104.2_I2016_RURA_2016_T_27",
        "104.2_I2016_SLUD_2016_T_14",
        "104.2_I2016_TACO_2016_T_15",
        "104.2_I2016_TICO_2016_T_26",
        "104.2_I2016_TRTE_2016_T_19",
        "104.2_I2016_VBES_2016_T_53",
    }


# Las exclusiones del cuadro 4.2.4 (distribuciones 104.x); las demás del módulo tienen su prueba.
EXCLUIDAS_104 = {clave: motivo for clave, motivo in EXCLUIDAS.items() if clave[1].startswith("104.")}


class Cuadro424Test(unittest.TestCase):
    def test_las_26_columnas_que_empalman_estan_excluidas_en_cada_frecuencia(self) -> None:
        excluidas = {clave[1] for clave in EXCLUIDAS_104}
        esperadas = EXCLUIDAS_424_M | EXCLUIDAS_424_T
        self.assertEqual(len(EXCLUIDAS_424_M), 26)
        self.assertEqual(len(EXCLUIDAS_424_T), 26)
        self.assertEqual(excluidas, esperadas)
        self.assertTrue(all(clave[0] == "datos.gob.ar" for clave in EXCLUIDAS))

    def test_las_12_primeras_posiciones_se_publican(self) -> None:
        # Nivel general, alimentos y bebidas no alcohólicas y diez rubros de alimentos y bebidas:
        # coinciden con su rótulo de abr-2016 a oct-2026 (hoja del INDEC y libro de aperturas).
        self.assertEqual(len(PUBLICADAS_424), 24)
        excluidas = {clave[1] for clave in EXCLUIDAS}
        self.assertFalse(PUBLICADAS_424 & excluidas)

    def test_cada_motivo_dice_los_dos_conceptos(self) -> None:
        for clave, motivo in EXCLUIDAS_104.items():
            with self.subTest(clave=clave):
                self.assertTrue(motivo.startswith("Empalme de dos conceptos: abr-dic 2016 «"))
                self.assertIn("libro de aperturas del INDEC", motivo)

    def test_el_nivel_general_de_148_1_no_se_publica_y_el_de_145_1_si(self) -> None:
        # 148.1 repite el nivel general de 145.1 con trimestres errados (jul-2026: 9.609,8 contra
        # 12.289,1, que es el promedio del IPC mensual del INDEC).
        nivel_148 = {clave[1] for clave in EXCLUIDAS if clave[1].startswith("148.1_IPC_NIVEL_")}
        self.assertEqual(len(nivel_148), 7)
        self.assertEqual(set(EXCLUIDAS) - set(EXCLUIDAS_104), {("datos.gob.ar", i) for i in nivel_148})
        self.assertFalse(any(clave[1].startswith(("145.1_", "148.1_IPC_ESTAC")) for clave in EXCLUIDAS))

    def test_el_caso_salud_trae_equipamiento_desde_2017(self) -> None:
        # 4.2.4 «Salud» (mensual): 2016 es Salud; desde ene-2017 son los valores de «Equipamiento y
        # mantenimiento del hogar» (fila 25 del libro de aperturas).
        self.assertEqual(
            EXCLUIDAS[("datos.gob.ar", "104.1_I2RGCV_2016_M_14")],
            "Empalme de dos conceptos: abr-dic 2016 «Salud» y desde ene-2017 «Equipamiento y mantenimiento "
            "del hogar» (fila 25 del libro de aperturas del INDEC)",
        )

    def test_las_excluidas_siguen_clasificadas_con_el_rotulo_de_la_fuente(self) -> None:
        campos, esperado = next((c, e) for c, e in CASOS if c["id"] == "104.1_I2SBCV_2016_M_49")
        self.assertIn(("datos.gob.ar", campos["id"]), EXCLUIDAS)
        self.assertEqual(clasificar(serie(**campos)), esperada(**esperado))


if __name__ == "__main__":
    unittest.main()
