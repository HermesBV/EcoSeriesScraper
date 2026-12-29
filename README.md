# EcoSeriesScraper

Descarga series económicas de distintas fuentes, actualiza `BD.xlsx` y mantiene el inventario multi-fuente `IndiceSeries.xlsx` que consume SeriesMacro.

## Organización

```text
main.py                         Ejecuta todos los scrapers
scrapers/scraper_IED.py         Procesa los ocho Excel del IED
scrapers/ied_inventory.py       Descubre series, metadatos y respaldo API
scrapers/scraper_BCRA_indices_tipo_cambio.py
scrapers/scraper_BCRA_datos_monetarios_diarios.py
scrapers/scraper_BCRA_tasas_depositos.py
scrapers/scraper_BCRA_com3500.py
scrapers/scraper_BCRA_bandas_cambiarias.py
scrapers/scraper_BCRA_mercado_cambios.py
scrapers/scraper_BCRA_cotizaciones.py
scrapers/scraper_BCRA_irfcl.py
scrapers/scraper_IIEP_tipo_cambio_real.py
scrapers/scraper_IIEP_reservas_internacionales.py
scrapers/scraper_IIEP_restriccion_cambiaria.py
scrapers/semilla_IIEP_incertidumbre.py
scrapers/iiep_incertidumbre_fuentes.py
scrapers/scraper_IIEP_actividad_provincial.py
scrapers/semilla_IIEP_inflacion_cronica.py
scrapers/semilla_IIEP_programas_estabilizacion.py
scrapers/scraper_BM_inflacion_anual.py
scrapers/scraper_INDEC_emae.py
scrapers/scraper_INDEC_sipm.py
scrapers/scraper_INDEC_isac.py
scrapers/scraper_INDEC_ipi_manufacturero.py
scrapers/scraper_INDEC_supermercados.py
scrapers/scraper_INDEC_comercio_exterior.py
scrapers/scraper_INDEC_ipc.py
scrapers/scraper_INDEC_pib.py
scrapers/scraper_INDEC_cuentas_internacionales.py
scrapers/scraper_INDEC_salarios.py
scrapers/scraper_MCH_sipa.py
scrapers/scraper_MCH_ripte.py
scrapers/scraper_BYMA_merval.py
scrapers/scraper_CICEC_indices_compuestos.py
scrapers/scraper_FRED_cpiaucsl.py
scrapers/scraper_Ambito_riesgo_pais.py
scrapers/scraper_Ambito_dolar_blue.py
scrapers/scraper_Ambito_dolar_mep.py
scrapers/scraper_MECON_hacienda.py
scrapers/scraper_MECON_imig.py
coyuntura/                      Excel de coyuntura del IIEP y su actualizador (ver coyuntura/README.md)
fuentes_BD/MECON/IED/           Excel fuente del IED
fuentes_BD/MECON/Hacienda/      Informes mensuales de Hacienda (IMIG y Base Caja)
fuentes_BD/BCRA/IndicesTipoCambio/ Excel fuente de ITCRM e ITCNM
fuentes_BD/BCRA/DatosMonetariosDiarios/ Libro oficial de datos monetarios diarios
fuentes_BD/BCRA/Cotizaciones/      Cotizaciones diarias descargadas de la API cambiaria
fuentes_BD/BCRA/IRFCL/             Dataset IRFCL del FMI, PDF mensuales y caché de notas
semillas/                       Semillas históricas: archivos cargados una vez (no se versionan) y registro.json (docs/semillas.md)
docs/                           Guía para incorporar fuentes y notas de método
series-tiempo-metadatos.csv     Catálogo de IDs y metadatos de datos.gob.ar
BD.xlsx                         Datos consolidados
IndiceSeries.xlsx               Inventario maestro multi-fuente
logs/                           Registro de ejecuciones
```

Cada fuente nueva suma `scrapers/scraper_<FUENTE>.py`, expone `ejecutar()` y guarda sus archivos en `fuentes_BD/<INSTITUCION>/<FUENTE>/`. `main.py` descubre y ejecuta esos módulos.

## Identidad e inventario

`Codificacion`, dentro de `IndiceSeries.xlsx`, es el inventario maestro. La identidad lógica es el par (`Código fuente`, `ID`). `ID` conserva el identificador nativo de la fuente; cuando la fuente no publica uno se asigna un identificador estable y descriptivo, nunca un correlativo. La combinación con `Código fuente` evita colisiones entre proveedores sin agregar un ID compuesto visible.

El inventario registra nombre, variable, unidad, valoración, descripción, frecuencia, ubicación física, procedencia, dataset, distribución, período desde/hasta y estado. También conserva institución, tema y cuatro niveles de anidado (`Área`, `Subárea 1`, `Subárea 2` y `Subárea 3`), que fija la taxonomía de `tools/taxonomia/` con un significado constante: indicador, cobertura o versión, apertura y medida (criterio en `docs/taxonomia.md`). La taxonomía también normaliza `Nombre serie`; el título tal como lo entrega la fuente queda en `Nombre fuente`, y `Clasificación` indica si los niveles vienen de una regla (`taxonomía`) o de la fuente. Los nombres pueden repetirse: dos series que miden lo mismo se llaman igual; la identidad de cada serie está en (`Código fuente`, `ID`) y las diferencias de fuente, frecuencia o período quedan en sus metadatos. `Valoración` clasifica precios corrientes o constantes cuando hay una señal explícita o el concepto es un importe contable nominal; usa `No aplica` para unidades físicas, tasas e índices, y `No informado` si falta evidencia suficiente. Las canastas de los datasets 444, 445 y 446 y los rubros en pesos del recurso 458.1 se verificaron como valores corrientes; la descripción general de un dataset no se aplica a todos sus recursos porque puede mezclar valores corrientes, constantes e índices.

`Grupo de hojas`, `Grupo de series 1` y `Grupo de series 2` son los agrupamientos anteriores a la taxonomía, derivados de hojas y títulos; quedan vacíos en las series con regla y se conservan sólo para las que todavía no la tienen. `Archivo origen` y `Hoja origen` siguen registrando la procedencia. Los problemas de datos detectados al escribir las reglas están en `docs/problemas_de_datos.md`.

Los temas públicos son los doce de `tools/taxonomia/arbol.py` (Actividad y producto, Precios, Trabajo e ingresos, Indicadores empresariales, Sociedad y demografía, Sector externo, Dinero y bancos, Finanzas públicas, Deuda y endeudamiento, Mercados financieros, Ciclo económico y Economía internacional), cada uno con sus subtemas (columna `Subtema`); además se admite «Sin clasificar». Los nombres anteriores («Actividad», «Moneda y sistema financiero») y otras variantes conocidas se reasignan; cualquier etiqueta nueva se rechaza para que se revise antes de ampliar la taxonomía. Las dimensiones, el organismo productor, «al día» y los repositorios se describen en `docs/taxonomia.md`.

## IED

El scraper descubre todas las series de los ocho libros IED cruzando sus IDs con `series-tiempo-metadatos.csv`. Extrae los valores prioritariamente de los Excel. Si un bloque existe pero su formato no puede interpretarse, consulta la API para esa serie. Nombre, unidades y descripción provienen del catálogo API.

Las hojas de salida se separan por archivo, hoja fuente y frecuencia. Las fechas se normalizan al inicio del período y se guardan como fechas reales. Antes de publicar `BD.xlsx`, el proceso reabre el temporal y comprueba dimensiones, encabezados, formatos, fechas presentes y ausencia de filas completamente vacías.

## Índices de tipo de cambio BCRA

`scraper_BCRA_indices_tipo_cambio.py` descarga los libros oficiales ITCRM e ITCNM e incorpora los índices multilaterales, todos los bilaterales y los ponderadores disponibles. Conserva frecuencia diaria y promedios mensuales en hojas separadas; las fechas mensuales se normalizan al primer día del mes. Desde el 19/10/2026 el BCRA publica los libros como `itcrm-serie.xlsx` e `itcnm-serie.xlsx` (los viejos quedaron congelados al 16/10 sin dar error) y revisó datos anteriores, sobre todo desde agosto de 2026; el scraper avisa en «Estado corrida» si el ITCRM diario tiene más de diez días o si la página deja de enlazar los libros que baja.

## Datos monetarios diarios BCRA

`scraper_BCRA_datos_monetarios_diarios.py` descarga `series.xlsm` e incorpora todas las columnas publicadas de base monetaria, reservas, depósitos, préstamos, tasas de mercado e instrumentos del BCRA. Usa los IDs nativos incluidos en `API_Series` y asigna una identidad estable por hoja y columna sólo cuando el libro no publica una correspondencia.

## Tasas y depósitos diarios BCRA

`scraper_BCRA_tasas_depositos.py` descarga `pas2026.xls` e incorpora las 19 hojas de series de tasas, montos colocados y saldos de depósitos. Como el libro repite códigos entre aperturas, cada ID combina la hoja y el código publicado.

## Tipo de cambio real histórico IIEP

`scraper_IIEP_tipo_cambio_real.py` empalma la serie mensual `Importación (implícito)` del IIEP con el promedio mensual oficial del ITCRB Estados Unidos. Reescala el tramo histórico en enero de 1997 y conserva sin cambios la serie BCRA desde ese mes. Esta serie alimenta la vista Daniel Heymann de SeriesMacro.

El inventario publica `ITCRB Estados Unidos (mensual)` como serie adicional, con unidad `Índice 17-dic-2015=100`. Su detalle es: «ITCRB Estados Unidos, empalme IIEP (hasta 1996-12) y BCRA (desde 1997-01) índice Laspeyres geométrico encadenado». Desde 1958-01 hasta 1996-12 usa `Importación (implícito)` del archivo IIEP, reescalada en 1997-01; desde 1997-01 usa el promedio mensual oficial ITCRB Estados Unidos del BCRA. La serie BCRA `ITCRB Estados Unidos` conserva su identidad y cobertura propias.

## Reservas internacionales

`scraper_BCRA_irfcl.py` incorpora la planilla de Reservas Internacionales y Liquidez en Moneda Extranjera (IRFCL) del BCRA: activos de reserva y su composición, drenajes predeterminados de la Sección II (con las bandas de vencimiento de II.2) y las tres partidas de custodia que el BCRA declara en las notas del país. Las partidas numéricas provienen del dataset IRFCL del FMI, donde el BCRA declara la misma planilla con su historia revisada; las notas sólo existen en los PDF del BCRA. `scraper_BCRA_cotizaciones.py` incorpora el tipo de pase y la cotización diaria del yuan.

`scraper_IIEP_reservas_internacionales.py` publica la base del DT-IIEP N° 126 (Impávido, Monteforte y Romero): reservas brutas, custodia, propias, prestadas, netas, netas según planilla, RIN-EFF, líquidas y propias líquidas. El pasado es la base entregada por los autores; los meses siguientes se calculan con su método. RIN-EFF no tiene fuente pública y queda fija. Detalle y validación en `docs/metodo_reservas_IIEP.md`.

## Indicadores de «Dollars Left Untouched» (IIEP, AAEP 2026)

`scraper_IIEP_restriccion_cambiaria.py` publica el índice de restricción a la compra de dólares para atesoramiento de personas humanas (R, de 0 a 100) y sus componentes: el puntaje de acceso A, que califica las reglas del BCRA, y el recargo impositivo T (impuesto PAIS más percepciones). Se calcula por código desde `scrapers/eventos/restriccion_cambiaria.json`, que se edita cuando el BCRA o ARCA cambian una regla.

`semilla_IIEP_incertidumbre.py` publica el índice de incertidumbre multidimensional (primer componente principal de quince variables, en desvíos estándar), su versión reducida de diez variables, la versión Google Trends (doce búsquedas) y la contribución de cada variable. Es una semilla (`docs/semillas.md`, caso b) con los parámetros estimados en la muestra del documento y congelados; los meses nuevos los calcula todos los días `scraper_IIEP_incertidumbre.py`, con las variables rehechas desde sus fuentes.

`iiep_incertidumbre_fuentes.py` reconstruye desde sus fuentes las quince variables del índice de incertidumbre, con la metodología del Excel de los autores: inflación (INDEC, con la historia empalmada del Excel hasta 2016) y su incertidumbre (aproximación recursiva al UC-SV de Stock y Watson), brecha y volatilidades del A3500 y del blue (BCRA y Ámbito), volatilidad de la BAIBAR y la BADLAR (BCRA), volatilidad del MERVAL (Garman–Klass: Ámbito y, desde octubre de 2026, el MSCI MERVAL de BYMA), riesgo país y su volatilidad (Ámbito), VIX (FRED), confianza del consumidor y en el gobierno (UTDT), EPU (policyuncertainty.com) y Google Trends. Devuelve la transformación mensual previa a la estandarización; no escribe la base. `python -m scrapers.iiep_incertidumbre_fuentes --validar <xlsx>` compara cada variable con «Variables Procesadas».

## Actividad Provincial

`scraper_IIEP_actividad_provincial.py` (código `iiep-actividad-provincial`) publica el índice mensual de actividad de las 24 jurisdicciones (Buenos Aires partida en Partidos del GBA y Resto), su agregado nacional, el total de Buenos Aires y la cuenta de jurisdicciones por encima de junio 2022, desde 2022: el EMAE por letra del INDEC desestacionalizado con X-13ARIMA-SEATS, ponderado por el VAB de 2004 y por el empleo asalariado registrado privado de cada jurisdicción en 2022 (OEDE/SIPA), sin administración pública. Corre justo después del EMAE (`DESPUES_DE` en `main.py`) y recalcula toda la serie cada mes. X-13 es el binario del Census (build 61): `tools/x13.py` lo toma de `X13_BINARIO` o de `~/.local/share/seriesm/x13/` y, si falta, lo baja y verifica su sha256; sin binario el scraper falla sin tocar la hoja. Detalle y validación en `docs/metodo_actividad_provincial_IIEP.md`.

## Inflaciones Crónicas (IIEP)

`semilla_IIEP_inflacion_cronica.py` carga el catálogo de brotes de inflación alta de Waldman (2026), «Chronic inflation and the costs of not addressing an upsurge in time» (documento de trabajo del IIEP-Baires, versión del 6 de junio de 2026): 286 brotes en 105 países (1961–2022), con su clasificación en crónicos, no crónicos y sin clasificar, y los que seguían abiertos a fines de 2025. Los brotes van a la hoja `IIEP Inflacion brotes`, que muestra SeriesMacro; al índice entran los brotes que empiezan cada año (total, crónicos y no crónicos). El catálogo validado se versiona en `scrapers/eventos/inflacion_cronica.json`.

## Programas de Estabilización (IIEP)

`semilla_IIEP_programas_estabilizacion.py` carga los 46 programas de estabilización de 13 países de América Latina (1970–2020) de Palazzo, Rapetti y Waldman (2025), «Stabilization programs in chronic-inflation countries: evidence from Latin America» (*Oxford Development Studies*), con su resultado y su ancla, en la hoja `IIEP Programas estabilizacion` (sin series en el índice). El catálogo validado se versiona en `scrapers/eventos/programas_estabilizacion.json`.

`scraper_BM_inflacion_anual.py` baja la inflación anual del IPC de esos 13 países, que la página de los programas usa de fondo: Ha, Kose y Ohnsorge (Banco Mundial) desde 1970, completada con el WDI fuera de su rango y donde trae un 0,0, y, para Nicaragua 1986–1994, con la CEPAL (1981–1985 sin dato). Guarda la fuente de cada año. Cada descarga tiene un plazo total por reloj y se valida antes de reemplazar la copia; si falla, usa la copia con un AVISO.

## Otras fuentes

Los scrapers BCRA de tipo de cambio A3500, bandas cambiarias y mercado de cambios procesan sus libros oficiales. El libro de datos monetarios diarios agrega debajo de las filas diarias promedios y variaciones mensuales («PM», «VFM», «VPM») fechados el primer día del mes; sólo se conservan las filas «D». Los scrapers INDEC incorporan EMAE, SIPM, ISAC, IPI manufacturero, supermercados y comercio exterior. El scraper MECON Hacienda permanece en pausa y fuera de la ejecución general hasta recibir nuevas instrucciones; `scraper_MECON_imig.py` reutiliza su descarga y publica sólo el Informe Mensual de Ingresos y Gastos (ingresos, gastos, resultados e intereses con sus aperturas, desde 2016), tomando de cada informe el mes publicado, el mismo mes del año anterior y, desde 2026, la hoja de mensualización del año en curso; el informe más reciente revisa a los anteriores. Cada módulo guarda sus descargas en `fuentes_BD/` y actualiza sólo las hojas que administra.

La segunda iteración suma IPC, PIB, cuentas internacionales y salarios del INDEC, y SIPA y RIPTE del Ministerio de Capital Humano. Los libros cuyo nombre depende del período se buscan desde el mes o trimestre actual hacia atrás, validando que la respuesta sea un Excel y no una página HTML de error. El IPC usa el libro sin fecha `sh_ipc_divisiones.xls`: el INDEC dejó de subir `sh_ipc_MM_AA.xls` en octubre de 2026 y la búsqueda hacia atrás tomaba sin aviso el libro anterior. Si ninguna descarga sirve, se reutiliza el libro guardado con un aviso. Cada hoja se examina para detectar fechas en filas o columnas. RIPTE se obtiene del PDF enlazado desde su página oficial y conserva la serie mensual desde julio de 1994. Las series nuevas incluyen clasificación institucional y valoración según los títulos y unidades publicados; cuando la evidencia no alcanza, la valoración queda sin informar.

`scraper_BYMA_merval.py` (código `byma-merval`, hoja `BYMA Merval D`) publica el Merval diario de BYMA Data (apertura, cierre, máximo, mínimo y variación diaria). El 19/10/2026 MSCI reemplazó a S&P como administrador del índice: el S&P Merval llega al 16/10/2026 y desde el 19/10 el MSCI MERVAL (base 100.000) se multiplica por 28,4894527 (cierre del S&P Merval del 16/10 sobre 100.000) para empalmarlo sin salto; el cierre publicado sin empalmar va en otra columna. BYMA Data sirve el histórico desde el 16/12/2024: cada corrida pide los últimos días y conserva lo que la base ya tiene. Completa la hoja «Merval» del Excel de coyuntura desde el 24/04/2025 (antes la cargaba el economista), con una nota en K1.

`scraper_CICEC_indices_compuestos.py` publica el ICA-ARG y el ILA-ARG del CICEc (Bolsas de Comercio de Rosario y Santa Fe): nivel, tasas mensual e interanual e índice de difusión de cada uno, más la serie de recesiones según el ICA-ARG. Toma de https://cicec.ar/base-de-datos el enlace al Excel del mes (cambia cada mes) y la serie de recesiones del gráfico de la página. La cita y el inicio del ILA-ARG en 2004 son provisorios hasta que confirmen los autores.

`scraper_FRED_cpiaucsl.py` descarga la serie mensual CPIAUCSL desde el CSV de FRED con fecha final abierta, por lo que incorpora automáticamente nuevas observaciones. La fuente original es U.S. Bureau of Labor Statistics; se trata de un índice desestacionalizado con base 1982-1984=100.

Los tres scrapers de Ámbito incorporan Riesgo País (en puntos), Dólar Blue (compra y venta) y Dólar MEP (referencia). La primera descarga conserva todo el historial que entrega cada fuente; luego se consulta desde siete días antes del último dato guardado y se reemplazan las fechas repetidas. Cuando la API bloquea la consulta directa, se usa Chrome en modo oculto. Las cotizaciones repetidas de una misma fecha se promedian. La referencia MEP comienza en marzo de 2020; la API rechaza el 13 al 17 de agosto de 2025 y esas fechas se registran en `fechas_no_disponibles.txt`.

## Excel de coyuntura

`coyuntura/coyuntura iiep reemplazar.xlsx` es el libro con el que el IIEP arma el informe de coyuntura. `python -m coyuntura.actualizador` lo completa con las series de `BD.xlsx` respetando su formato: filas nuevas entre el último dato y la barra azul que delimita los gráficos, fórmulas copiadas hacia abajo, imputaciones manuales conservadas, cuadros anuales de COMEX y Fiscal extendidos por año. Guarda una copia fechada en `coyuntura/bkp/` (meses cerrados en zip, se conservan dos) y copia el libro a `SeriesMacro/coyuntura/` para su descarga desde la web. Edita el libro con LibreOffice en Linux (`libreoffice-calc` y `python3-uno`; ahí `main.py` lo corre solo al terminar) y con Excel por COM en Windows. Detalles y criterios en `coyuntura/README.md`.

## Uso

Instalar dependencias con `pip install -r requirements.txt` y ejecutar `python main.py`; después, `python -m coyuntura.actualizador` para el Excel de coyuntura.

En el servidor (Debian, con `libreoffice-calc` y `python3-uno`) la corrida diaria es `servidor/corrida_diaria.sh`: instala lo que falte de `requirements.txt`, corre `main.py` (scrapers, calendario y Excel de coyuntura) y, recién cuando termina, copia `BD.xlsx` e `IndiceSeries.xlsx` a `$SERIESMACRO_DIR/bds/` y el Excel de coyuntura a `$SERIESMACRO_DIR/coyuntura/`. Los nombres de las carpetas no importan. Debe correr después de actualizar los dos repositorios desde GitHub:

```sh
30 2 * * * for r in /ruta/a/SeriesScraper /ruta/a/SeriesMacro; do cd $r && git fetch origin && { git reset --keep origin/main || git reset --hard origin/main; }; done >> /ruta/a/SeriesScraper/logs/cron.log 2>&1
0 3 * * * SERIESMACRO_DIR=/ruta/a/SeriesMacro sh /ruta/a/SeriesScraper/servidor/corrida_diaria.sh >> /ruta/a/SeriesScraper/logs/cron.log 2>&1
```

`BD.xlsx`, `IndiceSeries.xlsx`, el Excel de coyuntura y `calendario/` están en git, pero la corrida los reescribe en el servidor todas las noches: la versión buena es la del servidor, no la de GitHub. Por eso la actualización usa `git reset --keep` y no `--hard`: trae el código nuevo y conserva las planillas de la noche anterior. Con `--hard` volverían cada noche a la foto de GitHub, y se perderían la historia de la hoja `Estado corrida` y del calendario, los datos que una fuente con ventana corta ya no entrega y, si la corrida falla, la web quedaría con planillas viejas (en SeriesMacro, además, el índice de GitHub con la base de la noche anterior). `--keep` sólo se niega cuando un archivo que cambió en GitHub también cambió en el servidor, es decir, cuando alguien publicó planillas en `main`: entonces corre el `--hard` y esa noche manda GitHub. `.corrida/`, `.lote/`, `fuentes_BD/` y `logs/` están fuera de git y ninguno de los dos los toca.

Una corrida cortada (un reinicio, el proceso muerto) se retoma sola: `main.py` guarda en `.corrida/estado.json` el resultado de cada scraper cuyo lote ya se escribió y, si la corrida anterior empezó hace menos de 20 h (`--retomar-horas`), corre sólo los que faltaron, y después el calendario y la coyuntura; `--de-cero` corre todos. La base nunca queda a medio escribir (cada libro se escribe en un temporal que se renombra), no hace falta restaurarla. Cada lote tiene un tiempo máximo (`--tiempo-max`, 180 min por scraper, más 15 para escribir la base) y un candado (`.corrida/candado`) impide dos corridas a la vez; se libera solo si el proceso que lo tomó ya no existe. Detalle en `tools/corrida.py`.

`main.py` ejecuta los scrapers dentro de un lote (`tools/lote.py`): cada módulo fusiona sus hojas contra lo ya publicado, las deja en `.lote/` (un pickle por hoja, para no cargar la base entera en memoria) y `BD.xlsx` e `IndiceSeries.xlsx` se escriben y validan una sola vez al terminar, también cuando algún scraper falla. Antes cada módulo reescribía el libro de 40 MB (unos cinco minutos por scraper, más de dos horas por corrida); con el lote el tiempo lo fija la descarga. Un scraper ejecutado suelto escribe en el acto, como siempre. Pensado para un servidor de 2 GB: `main.py` sólo coordina y lanza cada lote de tres scrapers (`--volcar-cada`) en un proceso propio, que libera su memoria al terminar; si el sistema mata uno, se reintenta de a un scraper y la corrida sigue. `BD.xlsx` se lee y se escribe en modo secuencial (180 MB en vez de 2,4 GB) y el IED procesa un libro por vez (1,2 GB en vez de 5). El IED, el más pesado, corre último y en un lote propio. Cada lote deja en la hoja `Estado corrida` de `BD.xlsx` una fila por día con el resultado de cada scraper (OK o el error), los avisos de descarga, el commit en uso y los paquetes que faltan; como la base llega a la web, alcanza con bajarla para saber qué pasó en el servidor. `main.py` informa la hora de inicio, la duración de cada módulo y el total; reintenta cada scraper que falla (`--reintentos 2 --espera 60`) y escribe la base cada tres scrapers (`--volcar-cada N`; `0` = una sola vez al final) para acotar la memoria del servidor. Al terminar actualiza el calendario de publicaciones (`tools/calendario/`) y avisa las fuentes atrasadas.

Las series que una fuente deja de publicar no se borran del índice: quedan con `Estado = DISCONTINUADA` mientras su pestaña siga en `BD.xlsx` (el guardado conserva las columnas que la entrega nueva no trae). El IED tolera hasta un 2 % de series sin valores (hoy, el dataset 41.2 «Productos industriales» de datos.gob.ar) y las deja en el log en vez de marcar la corrida como fallida.

El scraper IED valida cada descarga antes de reemplazar la copia local. Si una actualización falla por red o TLS, reutiliza el último Excel válido y lo registra en el log.

## Calendario de publicaciones

`python -m tools.calendario` lee los calendarios oficiales y escribe tres archivos en `calendario/`:

- `publicaciones.json`: cada difusión con institución, título, fecha, hora argentina, período de referencia y los códigos fuente de la base que dependen de ella. La historia se acumula; cada lectura reemplaza sólo las fechas que cubre, de modo que una difusión reprogramada no queda duplicada.
- `publicaciones.ics`: el mismo calendario en iCalendar. Publicado en una URL, Google Calendar lo suscribe con «Otros calendarios → Desde URL».
- `estado.json`: por código fuente y frecuencia, el último dato en base, lo último publicado y la próxima difusión. `falta` indica un atraso confirmado por el calendario; `posible atraso`, que una fuente sin calendario superó la tolerancia de su frecuencia (30 días diarias, 75 mensuales, 200 trimestrales; SIPA 150 y RIPTE 110).

Calendarios leídos: INDEC (calendario de difusión, de tres meses atrás a tres adelante), BCRA (calendario anticipado NEDD/SDDS: balance semanal, planilla de reservas y Boletín Estadístico) BLS (`bls.ics`, sólo el CPI que la base toma de FRED) y CICEc (la próxima publicación que anuncia su Excel). Ámbito, los libros diarios del BCRA, MECON, MCH e IIEP no publican calendario y se controlan por tolerancia. Un calendario que no responde queda en `errores` y no impide leer los otros. Corre al final de `main.py`, en el servidor que ejecuta los scrapers; suelto, `python -m tools.calendario`.
