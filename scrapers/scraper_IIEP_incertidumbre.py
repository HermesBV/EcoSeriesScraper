"""Índice de incertidumbre multidimensional (IIEP), al día desde las fuentes de sus variables.

Las quince variables (y los doce términos de Google Trends de la versión GT) las arma
``iiep_incertidumbre_fuentes.variables()`` desde sus fuentes originales: lo que SeriesScraper ya
baja (Ámbito, BCRA, INDEC, FRED), lo lee de la base, y lo demás lo baja a
``fuentes_BD/IIEP/Incertidumbre/``. Acá cada variable se lleva a la escala de la muestra
del documento con una recta ajustada en los meses en común, y el índice se calcula con los
parámetros congelados de ``semilla_IIEP_incertidumbre.json``. Así la historia es la del documento
y los meses nuevos usan sus mismos pesos.

Si una fuente no responde, sus meses nuevos no salen (con un AVISO) y el índice queda en su último
mes completo; lo ya publicado no se borra. Si una variable rehecha desde la fuente no se parece a la
del documento (``R2_FUENTES``), el scraper termina con error y el nombre de la variable, sin tocar lo
publicado; el resto de la corrida sigue.
Corre al final (``AL_FINAL`` de ``main.py``), después de los scrapers de los que lee.
"""

from __future__ import annotations

from pathlib import Path

from scrapers import semilla_IIEP_incertidumbre as semilla
from scrapers.scraper_IED import guardar_datos_preservando_formato
from tools.generar_codificacion import generar

ARCHIVO_BD = Path(__file__).resolve().parents[1] / "BD.xlsx"

# Las variables rehechas desde la fuente no son idénticas a las del Excel (otras revisiones, otros
# días hábiles): la recta tiene que explicar casi toda la variación, pero no toda.
R2_FUENTES = 0.98


def procesar(variables=None) -> dict[str, object]:
    if variables is None:
        import importlib
        try:
            fuentes = importlib.import_module("scrapers.iiep_incertidumbre_fuentes")
        except ImportError:   # el módulo de fuentes todavía no está en esta rama
            print("IIEP incertidumbre: todavía no está el módulo de fuentes; queda lo publicado", flush=True)
            return {}
        variables = fuentes.variables()
    parametros = semilla.cargar_parametros()
    reanclado = semilla.reanclar(variables, parametros, r2_minimo=R2_FUENTES, sin_datos="aviso")
    datos = semilla.calcular(reanclado, parametros)
    # Sin SOLO_FECHAS_DE_LA_FUENTE: un mes que hoy no sale (una fuente caída) no borra el ya publicado.
    guardar_datos_preservando_formato(ARCHIVO_BD, {semilla.HOJA: datos}, {semilla.HOJA: semilla.FRECUENCIA}, {semilla.HOJA})
    generar(semilla.filas_indice(datos))
    resumen = {
        version: f"{datos.dropna(subset=[columna])['fecha'].max():%Y-%m}"
        for version, columna in semilla.COLUMNA_INDICE.items() if columna in datos and datos[columna].notna().any()
    }
    print(f"IIEP incertidumbre terminado: último mes por versión {resumen}", flush=True)
    return resumen


def ejecutar() -> None:
    procesar()


if __name__ == "__main__":
    ejecutar()
