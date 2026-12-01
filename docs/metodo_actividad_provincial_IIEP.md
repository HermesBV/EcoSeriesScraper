# Actividad Provincial (IIEP)

Índice mensual de actividad por jurisdicción desde enero de 2022: las 24 jurisdicciones, 23 provincias y CABA (Buenos Aires partida en Partidos del GBA y Resto de Buenos Aires) y un agregado nacional del mismo cálculo. Reproduce la hoja «2. Actividad Provincial» del Excel «Actividad provincial .xlsx» del IIEP. Autor: Joaquín Waldman (IIEP, UBA-CONICET).

- Código fuente `iiep-actividad-provincial`, hoja `IIEP Actividad Provincial M`, 28 series (`actividad-provincial-<jurisdicción>-m`, `actividad-provincial-nacional-m` y las dos derivadas de abajo).
- Unidad: «Índice ponderado (EMAE desestacionalizado; nivel no comparable entre jurisdicciones)», en niveles y sin redondear. La web ofrece además la base junio 2022 = 100, como el Excel.
- `scraper_IIEP_actividad_provincial.py` corre justo después de `scraper_INDEC_emae.py` (`DESPUES_DE` en `main.py`) y lee su hoja `INDEC EMAE Tabla Letras 9e569` con `tools.lote.leer_hoja`.


## Dos series derivadas, como en el Excel

- **Provincia de Buenos Aires (total)** (`actividad-provincial-provincia-de-buenos-aires-total-m`, base junio 2022 = 100): el promedio simple de Partidos del GBA y Resto de Buenos Aires, cada uno en base junio 2022 = 100. Es como la arma el Excel en la columna BG de «2. Actividad provincial»; no pondera por el tamaño de cada tramo.
- **Jurisdicciones por encima de junio 2022** (`actividad-provincial-jurisdicciones-por-encima-de-junio-2022-m`, de 0 a 24): cuántas de las 24 jurisdicciones (CABA, Buenos Aires completa y las otras 22 provincias) tienen su índice base junio 2022 = 100 por encima de 100, desde julio de 2022 (columnas BF:CC y CE del Excel). Se verifica contra el Excel mes a mes (`tests/`).

Los niveles de cada jurisdicción tienen su propia escala (los pesos de cada una no suman 1: de 0,880 en Formosa a 1,722 en Santa Cruz), así que no se comparan entre jurisdicciones: se comparan variaciones.

## Fórmula

Para cada jurisdicción p y mes t:

    I_p(t) = Σ_r  w_{p,r} · SA_r(t) · va_r / e_r

| Símbolo | Qué es | Fuente |
|---|---|---|
| r | 14 letras del EMAE base 2004: A B C D E F G H I J K M N O. Sin L (administración pública) ni impuestos | — |
| SA_r(t) | EMAE por letra, desestacionalizado con X-13ARIMA-SEATS sobre 2004-01 en adelante | INDEC `sh_emae_actividad_base2004.xls`, hoja «Tabla Letras» |
| va_r | VAB_r(2004) / (VAB total 2004 − VAB_L(2004)), a precios de 2004 | INDEC `sh_VBP_VAB_09_26.xls`, Cuadro 3, columna 2004 «Total» |
| w_{p,r} | Asalariados registrados privados de la letra en p / total de p, promedio de los 4 trimestres de 2022 («s.d.» = 0) | OEDE/SIPA, `provinciales_serie_empleo_trimestral_2dig_2.xlsx` |
| e_r | Lo mismo para el país: Σ_p niveles / Σ_p TOTAL | Ídem |

El agregado nacional usa w = e, o sea Σ_r va_r · SA_r(t): el EMAE por letra reagregado con el VAB de 2004, sin L.

### Constantes fijas

- **VAB 2004** (`VAB_2004`): niveles de las 16 letras y del total; las participaciones se derivan. Los valores de 2004 son definitivos (año base). Las 14 letras más P (servicio doméstico, 0,0077853…) suman 1; en el Excel P figura como «Impuestos netos de subsidios», pero numéricamente es P. P no se usa.
- **Empleo 2022** (`EMPLEO_2022`): niveles por jurisdicción × letra y TOTAL de cada hoja, de la edición al 4.º trimestre de 2024 del boletín trimestral del OEDE (sha256 `d1918371c1e696ff1821fe1a5d5bd6c5695935cfd96a96ad0676352c2269317e`). Es la única que reproduce los pesos del Excel con diferencia 0; las ediciones posteriores revisan 2022 (hasta 1,3e-2 a nivel de letra) y la URL cambia en cada una (`_N`). Para cambiar el año base: bajar a mano la edición nueva, recalcular los niveles y documentarlo acá.

## Desestacionalización (`tools/x13.py`)

- Escribe el mismo spec que `seasonal::seas()` (R, seasonal 1.11.0) con todo por defecto, corre X-13 con `-n -s` y toma la serie `s11` de SEATS (`final()`). Los datos van con 15 cifras significativas, como `write.table`.
- **Insumo redondeado.** Antes de X-13, el scraper redondea cada valor del EMAE por letra a `CIFRAS_INSUMO_X13 = 10` cifras significativas (`insumo_x13`). automdl (modelo ARIMA y outliers) está en el filo en algunas letras y cambia de camino con los últimos dígitos del insumo; v1 lee el EMAE de `BD.xlsx` y v2 de SQLite, y el mismo dato difiere en ~1e-14 entre los dos formatos. Con el redondeo las dos versiones le dan a X-13 exactamente el mismo insumo; la pérdida es ≤ 5e-10 relativa por valor. La v2 hace lo mismo con la misma constante: cambiarla en las dos a la vez.
- Binario: Census v1.1 build 61, variante html (el que compila `x13binary` ≥ 1.1.60). Se toma de `X13_BINARIO`; si no, de la caché `$XDG_DATA_HOME/seriesm/x13/x13as_html` (`~/.local/share/...`) si su sha256 es `d9acc321…1d1c`; si no, se baja `x13as_html-v1-1-b61.tar.gz` del Census, se verifica el sha256 del tarball (`116642e2e9508963a541634e806e11197a4a7c24b64d0abd70f8dac9204e961f`) y del binario y se deja en la caché. No se versiona. Si nada de eso funciona, el scraper falla con `X13NoDisponible` antes de escribir: la hoja queda como estaba.
- Es un ELF x86-64 estático. En un servidor aarch64 habría que compilar el Fortran del Census.
- Corre hasta 4 letras a la vez (hilos que lanzan subprocesos; ~80 MB cada uno): unos 6 s las 14 letras.
- La SA se recalcula entera en cada corrida, como hacía el Excel: **toda la historia del índice se revisa cada mes**. Además, la identificación automática de outliers de X-13 puede cambiar de camino con un dato nuevo.

## Validación contra el Excel

- Pesos de empleo derivados de `EMPLEO_2022` contra la hoja «Relativo a empleo provincia»: diferencia 0 en las 14 letras × 26 columnas.
- Con la SA del Excel (hoja «EMAE S.E VIENE DE R», R..AF), el índice da las columnas B..AA del Excel con diferencia relativa < 1e-12 (el resto viene de derivar va del VAB en niveles: 4e-16).
- Con el EMAE del INDEC publicado el 20/11/2026 (hasta 9/2026), redondeado a 10 cifras y desestacionalizado con X-13 b61 en Linux, las 14 letras reproducen la SA del Excel a ≤ 3e-9 relativo y el índice da las 26 columnas a ≤ 1,1e-9 relativo (prueba `CorridaRealTests`, tolerancia 1e-6). Da lo mismo leer el `.xls` del INDEC o la hoja de `BD.xlsx`.
- **Por qué hace falta el redondeo.** Sin él, la letra A dependía de los últimos bits del insumo, no del binario ni de Windows contra Linux: el mismo b61 de Linux, con el EMAE leído de `BD.xlsx`, reproducía las 15 letras A..O a ≤ 3e-8; con el `.xls` a precisión completa (o el SQLite de la v2, que es bit a bit igual), automdl elegía en A otros outliers de 2018 y el índice se apartaba hasta 8,8e-5 (Tucumán, 8/2026). Así v1 y v2 publicaban números distintos con el mismo EMAE.
- El redondeo común lo estabiliza hoy, pero no para siempre: con cada EMAE nuevo el modelo de alguna letra puede cambiar (es la revisión normal de una SA recalculada entera). Conviene mirar los `.mdl` de cada corrida (`tools.x13.correr(..., conservar=carpeta)`) y comparar modelo y outliers mes a mes.
- Pruebas: `tests/test_scraper_IIEP_actividad_provincial.py`, con fixtures chicos del volcado del Excel en `tests/fixtures/actividad_provincial/`. La corrida real con X-13 se saltea si no hay binario.
