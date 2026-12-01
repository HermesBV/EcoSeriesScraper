# Actividad provincial (IIEP)

Índice mensual de actividad por jurisdicción desde enero de 2022: las 24 provincias (Buenos Aires partida en Partidos del GBA y Resto de Buenos Aires) y un agregado nacional del mismo cálculo. Reproduce la hoja «2. Actividad provincial» del Excel «Actividad provincial .xlsx» del IIEP. Autoría: **a completar por Hermes** (los metadatos del Excel dan a María Pía Nicocia y sus vínculos apuntan a «Informes de coyuntura UBA»; no está confirmado).

- Código fuente `iiep-actividad-provincial`, hoja `IIEP Actividad Provincial M`, 26 series (`actividad-provincial-<jurisdicción>-m`, `actividad-provincial-nacional-m`).
- Unidad: «Índice (EMAE 2004=100, ponderado por empleo provincial)», en niveles y sin redondear. La web ofrece además la base junio 2022 = 100, como el Excel.
- `scraper_IIEP_actividad_provincial.py` corre justo después de `scraper_INDEC_emae.py` (`DESPUES_DE` en `main.py`) y lee su hoja `INDEC EMAE Tabla Letras 9e569` con `tools.lote.leer_hoja`.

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
- Binario: Census v1.1 build 61, variante html (el que compila `x13binary` ≥ 1.1.60). Se toma de `X13_BINARIO`; si no, de la caché `$XDG_DATA_HOME/seriesm/x13/x13as_html` (`~/.local/share/...`) si su sha256 es `d9acc321…1d1c`; si no, se baja `x13as_html-v1-1-b61.tar.gz` del Census, se verifica el sha256 del tarball (`116642e2e9508963a541634e806e11197a4a7c24b64d0abd70f8dac9204e961f`) y del binario y se deja en la caché. No se versiona. Si nada de eso funciona, el scraper falla con `X13NoDisponible` antes de escribir: la hoja queda como estaba.
- Es un ELF x86-64 estático. En un servidor aarch64 habría que compilar el Fortran del Census.
- Corre hasta 4 letras a la vez (hilos que lanzan subprocesos; ~80 MB cada uno): unos 6 s las 14 letras.
- La SA se recalcula entera en cada corrida, como hacía el Excel: **toda la historia del índice se revisa cada mes**. Además, la identificación automática de outliers de X-13 puede cambiar de camino con un dato nuevo.

## Validación contra el Excel

- Pesos de empleo derivados de `EMPLEO_2022` contra la hoja «Relativo a empleo provincia»: diferencia 0 en las 14 letras × 26 columnas.
- Con la SA del Excel (hoja «EMAE S.E VIENE DE R», R..AF), el índice da las columnas B..AA del Excel con diferencia relativa < 1e-12 (el resto viene de derivar va del VAB en niveles: 4e-16).
- Con el EMAE del INDEC publicado el 20/11/2026 (hasta 9/2026) y X-13 b61 en Linux, el resultado depende de los últimos bits del insumo, porque automdl elige el camino de outliers de la letra A según diferencias ínfimas:
  - Leyendo el `.xls` del INDEC a precisión completa (prueba `CorridaRealTests`): diferencia relativa máxima 8,8e-5 (Tucumán, 8/2026). La SA de A se aparta 0,035 desde 2022, como en `trabajo-provincial/X13.md`.
  - Leyendo la hoja de `BD.xlsx` (lo que hace el scraper; los valores difieren del `.xls` en ~6e-14 por el paso por xlsx): diferencia relativa máxima 1,6e-9 en las 26 columnas. En este caso A toma el mismo camino que la corrida de Windows del Excel.
  Las dos quedan dentro de la tolerancia de 1e-4. Ningún build de Linux reproduce las 16 letras a la vez, y con cada EMAE nuevo el modelo de cualquier letra puede cambiar.
- Pruebas: `tests/test_scraper_IIEP_actividad_provincial.py`, con fixtures chicos del volcado del Excel en `tests/fixtures/actividad_provincial/`. La corrida real con X-13 se saltea si no hay binario.
