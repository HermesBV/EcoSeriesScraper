# Instrucciones de organización

- Cada fuente tiene un único módulo `scrapers/scraper_<FUENTE>.py`, expone `ejecutar()` y guarda entradas en `fuentes_BD/<INSTITUCION>/<FUENTE>/`.
- Un archivo histórico que alguien pasa a mano (una semilla) sigue `docs/semillas.md`: va a `semillas/<código fuente>/` (no a `fuentes_BD/`), se carga una vez en `BD.xlsx`, que pasa a ser la fuente de ese tramo, y se anota en `semillas/registro.json`. Los scrapers lo leen con `tools.semillas.tramo_historico`; una serie sólo histórica va en `scrapers/semilla_<FUENTE>.py`, que `main.py` no corre.
- `main.py` sólo orquesta scrapers; no contiene lógica de una fuente. Corre los módulos dentro de `tools.lote.abrir()`: `guardar_datos_preservando_formato` y `generar` acumulan hojas e inventario en memoria y `BD.xlsx` e `IndiceSeries.xlsx` se escriben una sola vez al final (también si un scraper falló). Un scraper que lee hojas de otro debe usar `tools.lote.leer_hoja` para ver lo pendiente. Suelto, cada scraper sigue escribiendo en el acto.
- `main.py` corre el IED al final y en su propio lote (`AL_FINAL`): es el más pesado y, si el proceso muere ahí, lo anterior ya quedó escrito. Cada lote anota en la hoja `Estado corrida` de `BD.xlsx` (una fila por día, sin series en el índice) el resultado de cada scraper, sus avisos de descarga, el commit en uso y los paquetes de Python que faltan: bajando la base desde la web se ve qué pasó en el servidor.
- Una corrida cortada se retoma: `.corrida/estado.json` guarda el resultado de cada scraper cuyo lote se escribió, y la siguiente (antes de 20 h) corre sólo los que faltaron; `--de-cero` la evita. Cada lote corre con tiempo máximo (`--tiempo-max`) en su propio grupo de procesos, y `.corrida/candado` impide dos corridas a la vez (`tools/corrida.py`). Toda escritura de la base va a un temporal que se renombra.
- Memoria: el servidor tiene 2 GB. `main.py` no importa pandas y corre cada lote (`--volcar-cada 3`) en un proceso aparte (`--lote`, uso interno). Nunca cargar `BD.xlsx` ni un libro grande con `load_workbook` en modo normal: `guardar_datos_preservando_formato` lee y escribe en modo secuencial. El actualizador de coyuntura hace sus lecturas con openpyxl en procesos que terminan antes de abrir LibreOffice (1,1 GB).
- No dejar scripts de depuración en la raíz. Las validaciones reutilizables pertenecen a `tests/` o al módulo correspondiente.
- Al agregar, renombrar o quitar una fuente, actualizar este archivo y `README.md`.

## Inventario multi-fuente

- `Codificacion` en `IndiceSeries.xlsx` es el inventario maestro; `BD.xlsx` contiene sólo datos.
- La clave natural es (`Código fuente`, `ID`). `ID` conserva el identificador nativo; si la fuente no publica uno, se asigna un identificador estable y descriptivo, nunca un correlativo.
- Nunca inventar correlativos ni modificar el ID nativo para clasificar una serie.
- Cada scraper sólo reemplaza las filas y hojas que administra; debe preservar fuentes ajenas. Las series de un código que la entrega nueva ya no trae quedan en el índice con `Estado = DISCONTINUADA` mientras exista su pestaña (`_discontinuadas` en `tools/generar_codificacion.py`); nunca se borran datos de `BD.xlsx` por una serie que la fuente dejó de publicar.
- Registrar como mínimo nombre, variable, unidades, valoración, descripción, frecuencia, hoja y columna de datos, origen, URL, rango temporal, estado y método usado para obtener valores.
- Una modificación del esquema exige actualizar el generador, la web, las pruebas y la documentación.
- `Nombre fuente` guarda el título tal como lo entrega cada fuente; `Nombre serie` es el nombre normalizado. Los scrapers siguen entregando el título de la fuente en `Nombre serie`: el generador lo copia a `Nombre fuente` y después aplica la taxonomía.

## Taxonomía

- El anidado (`Tema`, `Área`, `Subárea 1` a `3`) y el nombre de cada serie los fija `tools/taxonomia/` al final de `_normalize_inventory`, con el criterio de `docs/taxonomia.md`: Tema > Indicador > Cobertura o versión > Apertura > Medida. La institución es un atributo, no un nivel.
- Dos series que miden lo mismo llevan el mismo nombre aunque difieran en institución, frecuencia, período o base; la identidad es (`Código fuente`, `ID`). No agregar sufijos para hacer únicos los nombres.
- Las reglas leen sólo campos de la fuente (`Nombre fuente`, `ID`, `Variable`, `Descripción`, `Hoja origen`…), nunca `Nombre serie` ni la clasificación previa. No cambian `ID`, `Código fuente`, `Institución`, `Pestaña BD` ni `Columna BD`.
- Al sumar o cambiar una fuente, escribir o ajustar su módulo de reglas y correr `python -m tools.taxonomia.revisar --fuente <código>` hasta que no queden series sin regla ni problemas. `Clasificación = fuente` en el índice marca una serie sin regla.
- Los acuerdos entre módulos (tipos de cambio, grafía de sectores) van en `tools/taxonomia/armonizar.py`.
- `Estado = EXCLUIDA` marca una serie que no se publica (columna que no es serie, copia exacta, contenido que no corresponde a su rótulo). Lo fijan `EXCLUIDAS` y `HOJAS_EXCLUIDAS` de los módulos de reglas, con dos confirmaciones independientes por caso; los scrapers no lo usan. La lista y los errores de extracción pendientes están en `docs/problemas_de_datos.md`.

## IED

- IED comprende los ocho libros definidos en `EXCEL_URLS`.
- Las series se descubren cruzando IDs presentes en los libros con `series-tiempo-metadatos.csv`; no usar una lista manual tipo `Codigos.xlsx`.
- Los valores vienen del Excel IED y la API se usa sólo como respaldo ante un fallo de interpretación.
- Separar hojas de salida por libro, hoja fuente y frecuencia.
- Las fechas son valores comparables, nunca strings: inicio del año, semestre, trimestre o mes; fecha exacta para datos diarios.
- Guardar de forma atómica y reabrir el temporal para validar dimensiones, encabezados, fechas, formato y filas vacías.

## BCRA

- `scraper_BCRA_indices_tipo_cambio.py` administra ITCRM, ITCNM, sus bilaterales y ponderadores desde los dos Excel oficiales.
- La vista Heymann de SeriesMacro consume el promedio mensual de `ITCRB Estados Unidos`; conservar estable su identidad nativa y la hoja mensual.
- Desde octubre de 2026 el BCRA responde 403 a `ITCRMSerie.xlsx` e `ITCNMSerie.xlsx` si el cliente no se presenta como navegador: el scraper pide primero identificado y, ante un 403, repite con cabeceras de navegador (`CABECERAS_NAVEGADOR`). La API monetaria del BCRA no publica el ITCRM y datos.gob.ar lo dejó en enero de 2026. En el Excel de coyuntura, TCR diario sigue días corridos (`dias_corridos`).
- `scraper_BCRA_datos_monetarios_diarios.py` administra todas las series de `series.xlsm`.
- Conservar los IDs nativos de `API_Series`; para columnas sin correspondencia usar un ID estable basado en hoja y columna.
- `scraper_BCRA_tasas_depositos.py` administra las 19 hojas de datos de `pas2026.xls`.
- En `pas2026.xls`, identificar cada serie con `hoja|código publicado`, porque los códigos se repiten entre hojas.
- `scraper_BCRA_com3500.py`, `scraper_BCRA_bandas_cambiarias.py` y `scraper_BCRA_mercado_cambios.py` administran sus respectivos libros oficiales.
- El generador conserva la clasificación de series existentes por (`Código fuente`, `ID`) y la hereda para nuevas series del mismo dataset.
- `scraper_BCRA_comunicaciones.py` no se usa en este repositorio: `main.py` lo excluye y sus documentos no se publican en SeriesMacro. Se conserva porque lo usa otro repositorio; no eliminarlo.
- `scraper_BCRA_cotizaciones.py` descarga de la API cambiaria del BCRA el tipo de pase y el tipo de cotización diarios de las monedas en `MONEDAS` (hoy CNY), por año y con siete días de solapamiento.
- `scraper_BCRA_irfcl.py` administra la planilla IRFCL: las partidas numéricas vienen del dataset IRFCL del FMI (sector autoridad monetaria, declarado por el BCRA, historia revisada desde 2000-09) y las partidas de custodia de la nota del país sobre II.1, leídas de los PDF mensuales del BCRA (desde 2007-10). Conserva los signos publicados.
- Las series que miden saldo, composición o variación de reservas llevan Tema «Sector externo» para todas las instituciones (`unificar_tema_reservas` en `tools/temas.py`); los pasivos y contrapartidas del balance del BCRA siguen en «Moneda y sistema financiero». Área y subáreas no se modifican.

## INDEC y MECON

- `scraper_INDEC_emae.py`, `scraper_INDEC_sipm.py`, `scraper_INDEC_isac.py`, `scraper_INDEC_ipi_manufacturero.py`, `scraper_INDEC_supermercados.py` y `scraper_INDEC_comercio_exterior.py` administran sus respectivas tablas INDEC.
- EMAE, ISAC, IPI, supermercados y comercio exterior usan `extract_tables(..., ids_estables=True)`: el ID es `archivo|hoja|rótulo` y la columna de BD el rótulo propio de la columna, sin el título del cuadro (trae el período y cambia cada mes) ni el número de columna (cambia si el INDEC inserta una). Migrados el 01/11/2026; el mapeo de coyuntura usa estos IDs.
- Una hoja propia que la entrega nueva no trae no se borra de `BD.xlsx`: sus series quedan DISCONTINUADA.
- `scraper_MECON_hacienda.py` está en pausa: no incluirlo en la ejecución general ni publicar sus series hasta recibir nuevas instrucciones. `scraper_MECON_imig.py` reutiliza su descarga y publica sólo el Informe Mensual de Ingresos y Gastos (hoja `MECON IMIG M`, código `mecon-imig`, ID = slug del concepto): el informe más reciente revisa los meses anteriores y «Mensualizacion» cubre el año en curso.
- `scraper_BCRA_datos_monetarios_diarios.py` conserva sólo las filas con «Tipo de serie» D; las filas PM/VFM/VPM del libro oficial pisaban los saldos del primer día de cada mes.
- Las columnas de fechas de INDEC/MCH admiten texto («feb-15», «dic-25*») y trimestres provisorios («2025T4*»); sin eso SIPA A.4 se cortaba en 2015 y CIN Cuadro 1 en 2023.
- `scraper_INDEC_ipc.py`, `scraper_INDEC_pib.py`, `scraper_INDEC_cuentas_internacionales.py` y `scraper_INDEC_salarios.py` incorporan los libros de la segunda iteración. Para nombres con mes o trimestre, prueban períodos anteriores hasta encontrar un Excel válido; los datos pueden venir en filas o columnas.
- El IPC se descarga de `sh_ipc_divisiones.xls`, que el INDEC actualiza en el lugar: desde octubre de 2026 dejó de subir `sh_ipc_MM_AA.xls` (nombrado por mes de publicación, no de dato) y la búsqueda hacia atrás caía sin aviso en el libro del mes anterior.
- `scraper_INDEC_ipc_aperturas.py` (`indec-ipc-aperturas`) lee `sh_ipc_aperturas.xls`, también actualizado en el lugar: un bloque por región en cada hoja (índice, variación mensual e interanual). Sólo toma las aperturas más finas que las divisiones; el nivel general y las doce divisiones ya los publica `indec-ipc`.
- `tools/calendario/` lee los calendarios oficiales que existen (INDEC: calendario de difusión; BCRA: calendario anticipado NEDD/SDDS; BLS: `bls.ics`, para el CPI de FRED) y escribe `calendario/publicaciones.json` (acumula historia: cada lectura reemplaza sólo su ventana de fechas), `calendario/publicaciones.ics` (para suscribirse desde Google Calendar) y `calendario/estado.json`. El estado compara, por (`Código fuente`, `Frecuencia`), la `Fecha fin` del índice con el último período difundido (`falta`) o, sin calendario, con la tolerancia de su frecuencia (`posible atraso`). Corre al final de `main.py`, en el servidor que ejecuta los scrapers (suelto: `python -m tools.calendario`); no lleva tarea programada propia. Al sumar una fuente con calendario, mapear su título a códigos (`PUBLICACIONES` en `indec.py`, `CODIGOS` en `bcra.py` y `bls.py`); si no tiene, revisar su tolerancia. Los pedidos se identifican como `SeriesScraper/1.0`.

## Ministerio de Capital Humano

- `scraper_MCH_sipa.py` incorpora las estadísticas SIPA del último libro mensual válido.
- `scraper_MCH_ripte.py` localiza el enlace PDF vigente en la página oficial y extrae la serie mensual histórica RIPTE.

## Estados Unidos

- `scraper_FRED_cpiaucsl.py` descarga el CSV CPIAUCSL de FRED, conserva el ID nativo y atribuye la serie a U.S. Bureau of Labor Statistics.

## Ámbito

- `scraper_Ambito_riesgo_pais.py`, `scraper_Ambito_dolar_blue.py` y `scraper_Ambito_dolar_mep.py` descargan sus históricos de la API de Ámbito con Chrome oculto cuando la consulta directa recibe 403.
- La primera descarga conserva todo el histórico disponible. Las siguientes reanudan desde siete días antes de la última observación y reemplazan las fechas repetidas; dos cotizaciones de la misma fecha se promedian.
- El endpoint de referencia MEP empieza en 2020 y puede fallar en tramos con datos faltantes. La descarga inicial separa años y luego tramos más chicos; las fechas que la API rechaza se registran sin inventar valores.

## IIEP

- `scraper_IIEP_tipo_cambio_real.py` administra la serie mensual histórica de TCR bilateral con Estados Unidos.
- El tramo `Importación (implícito)` se reescala en enero de 1997 y sólo se usa antes de esa fecha; desde enero de 1997 se conserva el promedio mensual BCRA sin modificaciones.
- La vista Heymann consume la serie empalmada con código fuente `iiep` e ID `itcrb-eeuu-empalmado-importacion-m`.
- `scraper_IIEP_reservas_internacionales.py` (código `iiep-rin`) publica las nueve series del DT-IIEP N° 126. Hasta `CORTE_HISTORICO` usa la base de los autores; después calcula con su método desde las hojas `BCRA IRFCL M` y `BCRA Cotizaciones D`, por lo que debe correr después de los scrapers BCRA. RIN-EFF no se actualiza. El método y su validación están en `docs/metodo_reservas_IIEP.md`.
- `scraper_IIEP_restriccion_cambiaria.py` (código `iiep-restriccion`) calcula el índice de restricción a la compra de dólares para atesoramiento de «Dollars Left Untouched» (AAEP 2026): R = 100 − (100 − A)/(1 + T/100), con el puntaje de acceso A y el recargo T vigentes el último día de cada mes. No baja nada: los eventos (Comunicaciones del BCRA, impuesto PAIS y percepciones) están en `scrapers/eventos/restriccion_cambiaria.json` y se editan cuando cambia una regla, moviendo `revisado_hasta`. La historia hasta 2026-08 es la del documento; desde 2026-09 la extiende el equipo con el mismo criterio. El scraper controla el JSON antes de publicar: la historia 2006-01 a 2026-08 tiene una huella fija (`HUELLA_HISTORIA`), A tiene que estar en la escala del documento (`ACCESOS_VALIDOS`), el recargo no pasa de `RECARGO_MAXIMO` y `revisado_hasta` no puede ser futuro ni dejar afuera meses ya publicados. Publica también la hoja `IIEP Restriccion eventos` (sin series en el índice) que muestra SeriesMacro.
- `semilla_IIEP_incertidumbre.py` (código `iiep-incertidumbre`, semilla caso b de `docs/semillas.md`) publica el índice de incertidumbre multidimensional del mismo documento, su versión reducida, la versión Google Trends (doce búsquedas; no está en el documento, la agregan los autores) y la contribución de cada una de sus quince variables. Los parámetros de la estimación del documento (muestra 2004-01 a 2026-04) están congelados en `semilla_IIEP_incertidumbre.json`, estimados en esa muestra con los datos de EPU y de los doce términos de Google Trends de 2026-01 a 2026-04 reconstruidos desde su fuente (`RECONSTRUIDOS`: en el Excel esas filas de «Mensual» quedaron corridas de columna; `estimacion_del_excel` guarda la del Excel tal cual, que es la del documento). La historia no cambia y cada mes nuevo se calcula con los mismos pesos. Para volver a congelar: `python -m scrapers.semilla_IIEP_incertidumbre congelar <xlsx>` (usa la caché de `fuentes_BD/IIEP/Incertidumbre/`). Se actualiza todos los días con `scraper_IIEP_incertidumbre.py` (en `AL_FINAL` de `main.py`): rehace las quince variables desde sus fuentes (`iiep_incertidumbre_fuentes.py`), las lleva a la escala de la muestra y calcula los meses nuevos con los parámetros congelados. Como respaldo, un Excel nuevo de los autores se carga con `python -m tools.semillas cargar semilla_IIEP_incertidumbre --paso Hermes`.
- `iiep_incertidumbre_fuentes.py` (sin prefijo `scraper_`: `main.py` no lo corre solo) arma las quince variables del índice de incertidumbre desde sus fuentes: `variables()` devuelve, por mes, `x` (la transformación previa al z, con los nombres de «Variables Procesadas») y el nivel de los doce términos de Google Trends. No escribe la base: lo usa el scraper del índice, que reancla. Las transformaciones, sin red, están en `tools/incertidumbre.py`; los tramos que no tienen fuente en línea (IPC empalmado hasta 2016-12, MERVAL Garman–Klass hasta 2026-06, niveles de Google Trends hasta 2025-12), congelados en `scrapers/iiep_incertidumbre_historia.json`. Las bajadas van a `fuentes_BD/IIEP/Incertidumbre/`. El S&P Merval se dejó de publicar el 16/10/2026: desde el 19/10 el OHLC diario sale del MSCI MERVAL, del histórico de BYMA Data (`historiaByma`, se pide en tramos de 90 días, se descartan los días con cierre 0) y no hace falta empalmar el nivel porque Garman–Klass usa razones del mismo día. Si Google Trends no responde y no hay copia propia, se usa la copia versionada de `scrapers/iiep_incertidumbre_trends/`. Google Trends se pide a lo sumo cada siete días, un término cada 65 s, con el mismo User-Agent siempre (ni proxies ni otra identidad). Un 429, un 5xx o un corte de red se reintentan hasta tres veces, esperando 60, 120 y 240 s (o lo que pida `Retry-After`, con tope de 600 s). Cada término se guarda apenas llega, así que la corrida siguiente sigue con los que faltan. Si Google bloquea (captcha, `/sorry/`, 429 persistente), la corrida corta, deja la copia y anota en `trends/bloqueo.txt` hasta cuándo no pedir (6 h como mínimo). Los doce términos tardan unos 13 a 20 minutos. A mano: los CSV de la web en `fuentes_BD/IIEP/Incertidumbre/trends_manual/`. Donde el Excel de los autores y el documento difieren, manda el Excel (está anotado en cada función). Validar contra un Excel nuevo: `python -m scrapers.iiep_incertidumbre_fuentes --validar <xlsx>`.
- `scraper_IIEP_actividad_provincial.py` (código `iiep-actividad-provincial`, hoja `IIEP Actividad Provincial M`) calcula la actividad provincial desde la hoja `INDEC EMAE Tabla Letras 9e569`, así que corre justo después de `scraper_INDEC_emae` (`DESPUES_DE` en `main.py`; un scraper que lee la hoja de otro se registra ahí). Desestacionaliza las 14 letras con `tools/x13.py` (binario Census b61, nunca versionado) y deja fijos el VAB 2004 y el empleo 2022 por jurisdicción. Método y validación en `docs/metodo_actividad_provincial_IIEP.md`.

## Inflaciones Crónicas y Programas de Estabilización (IIEP)

Dos indicadores separados (hasta el 1/12/2026 eran uno):

- `semilla_IIEP_inflacion_cronica.py` (código `iiep-inflacion-cronica`, semilla caso b de `docs/semillas.md`): el catálogo de brotes de inflación alta de Waldman (2026), documento de trabajo del IIEP-Baires (versión del 6 de junio de 2026): 286 brotes en 105 países, 1961–2022, con su clasificación (101 crónicos, 181 no crónicos, 4 sin clasificar) y `en_curso` (los 18 abiertos a fines de 2025, Tabla A.2). El crudo (`Inflaciones crónicas.xlsx`) va a `semillas/iiep-inflacion-cronica/`; `armar` lo valida y escribe `scrapers/eventos/inflacion_cronica.json`; `cargar --paso Hermes` escribe la hoja anual `IIEP Brotes inflacion A` (total, crónicos y no crónicos que empiezan cada año; tres series en el índice) y la hoja de eventos `IIEP Inflacion brotes` (sin series), y registra el crudo. La cita es Waldman (2026); no se cita otra versión.
- `semilla_IIEP_programas_estabilizacion.py` (código `iiep-programas-estabilizacion`, caso b sólo eventos, sin series en el índice): los 46 programas de Palazzo, Rapetti y Waldman (2025) con su resultado y su ancla. El crudo (`programas.csv`) va a `semillas/iiep-programas-estabilizacion/`; `armar` valida 46, 12/8/26 y 29/17 y escribe `scrapers/eventos/programas_estabilizacion.json`; `cargar --paso Hermes` escribe la hoja de eventos `IIEP Programas estabilizacion`, quita la anterior `IIEP Inflacion programas` (`quitar_hojas`, en modo secuencial) y registra el crudo.
- El paper identifica los programas de Bolivia 1985 y Nicaragua 1988 sólo por el año: la asignación del resultado y el ancla a cada mes es de Series Macro, consistente con sus tablas 2, 3 y 7, y se dice en la página (`NOTA_MESES`). Los JSON versionados no guardan notas de trabajo: este repo es público.
- En las hojas de eventos la base uniría las filas del mismo mes: `fecha` es el primer día del mes más un ordinal (1990-08-01, 1990-08-02). El mes verdadero está en `Mes`, el ordinal en `Orden en el mes` y la primera fila de `Nota` lo dice para quien baje la base.
- `scraper_BM_inflacion_anual.py` (código `bm-inflacion`, institución Banco Mundial; va con los programas) publica la inflación anual del IPC (variación del promedio anual) de los 13 países de los programas, hoja `BM Inflacion anual A`. Ha, Kose y Ohnsorge (`hcpi_a`) en el rango de cada país (hoy 1970–2024) y el WDI (`FP.CPI.TOTL.ZG`) fuera; el WDI también donde HKO trae un 0,0 exacto (Ecuador 1971–1973 y 1978, Bolivia 1971); la CEPAL (CEPALSTAT 365, IPC de Managua, promedio anual) para Nicaragua 1986–1994; Nicaragua 1981–1985 sin dato (el índice de la CEPAL no tiene precisión y HKO está desfasada un año). Una columna `Fuente: <país>` dice cuál rige cada año; sin empalmes ni interpolación, con 7 cifras significativas. Cada descarga va por bloques con un plazo total por reloj (120 s HKO, 60 s el WDI y la CEPAL) y se valida antes de reemplazar la copia; si falla, usa la copia y escribe «AVISO BM inflación». Si la CEPAL falla sin copia, Nicaragua 1981–1994 queda vacía y los otros países se publican igual. HKO y la CEPAL se vuelven a pedir una vez por semana, condicional (ETag o Last-Modified). `tools/calendario` le da 900 días de tolerancia: el dato anual llega a mediados del año siguiente.
- Taxonomía en `tools/taxonomia/inflacion_cronica.py`: Precios > Brotes de inflación alta, y la inflación de cada país con el IPC (con el país como cobertura, como Estados Unidos; Argentina también, para no confundirse con el IPC del INDEC).

## Excel de coyuntura

- `coyuntura/coyuntura iiep reemplazar.xlsx` es el libro del economista; `python -m coyuntura.actualizador` lo actualiza desde `BD.xlsx` después de los scrapers (nunca vuelve a descargar fuentes). Requiere Excel (COM) y el libro cerrado.
- El libro se edita con LibreOffice en Linux y con Excel en Windows, detrás de la misma interfaz (`actualizador/motor.py`, `libreoffice.py`, `excel_com.py`): ningún otro módulo llama a COM ni a UNO. Los gráficos ya no importan; las fórmulas sí. En Linux `main.py` corre el actualizador al final.
- El mapeo vive en `coyuntura/actualizador/mapeo.py` por (`Código fuente`, `ID`); al cambiar una fuente, correr `python -m coyuntura.herramientas.verificar_mapeo`.
- Respetar el formato del economista: filas nuevas entre el último dato y la barra azul, fórmulas copiadas hacia abajo, imputaciones manuales conservadas, COMEX con fechas hasta diciembre y barra fija. Criterios completos en `coyuntura/README.md`.
- La hoja «Fuentes y Esquema» vive aparte en `coyuntura/coyuntura iiep fuentes y esquema.xlsx`, ignorada por git en los dos repositorios: no volver a incluirla en el libro publicado ni versionarla.
- `bkp/` guarda una copia por actualización (sufijo AAMMDD); los meses cerrados se comprimen en zip y se conservan dos. `bkp/`, `logs/` y `.trabajo/` no se versionan.
- El Excel publicado se copia a `SeriesMacro/coyuntura/` para la descarga con «abrete sesamo».

## Documentación de trabajo

- `docs/guia_incorporar_fuentes.md` reúne el recorrido y las decisiones habituales para sumar fuentes. Ampliarla cuando una fuente nueva enseñe algo reutilizable.
