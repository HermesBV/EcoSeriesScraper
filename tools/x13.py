"""Desestacionalización con X-13ARIMA-SEATS, como ``final(seas(x))`` del paquete R ``seasonal`` por defecto.

Escribe el mismo .spc que arma ``seasonal::seas()`` (1.11.0) sin argumentos, corre el binario del
Census y lee la serie ``s11`` de SEATS, que es la que devuelve ``final()`` cuando no hay spec
``force``. Validado contra R 4.5.3 + seasonal 1.11.0 + x13binary 1.1.61.2 en Linux (diferencia 0 en
12 de 16 letras del EMAE y ≤ 1,2e-6 en las demás).

El binario es el del Census, v1.1 build 61, variante html (el que compila ``x13binary`` desde la
1.1.60). Se resuelve en este orden:

1. La variable de entorno ``X13_BINARIO`` (si está y no sirve, es un error: no se busca otro).
2. La caché ``$XDG_DATA_HOME/seriesm/x13/x13as_html`` (``~/.local/share/...``), si su sha256 es el esperado.
3. Si falta o no coincide, se baja el tarball oficial, se verifica su sha256, se extrae sólo
   ``x13as/x13as_html`` a la caché y se marca ejecutable (sin sudo). Si no se puede, ``X13NoDisponible``.

El binario no se versiona. Es un ELF x86-64 estático: corre en cualquier Debian x86-64.

Cada serie tarda ~1,3 s y usa ~80 MB. ``desestacionalizar_columnas`` corre varias a la vez en hilos
(cada una es un subproceso): no duplica pandas en memoria como un pool de procesos.
"""

from __future__ import annotations

import hashlib
import io
import os
import subprocess
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

VARIABLE_ENTORNO = "X13_BINARIO"
URL_TARBALL = ("https://www2.census.gov/software/x-13arima-seats/x13as/unix-linux/program-archives/"
               "x13as_html-v1-1-b61.tar.gz")
SHA256_TARBALL = "116642e2e9508963a541634e806e11197a4a7c24b64d0abd70f8dac9204e961f"
MIEMBRO_TARBALL = "x13as/x13as_html"
SHA256_BINARIO = "d9acc3214b21428ef4b4356d8118e5a97a2e7dc2d08d570d2642068c92dc1d1c"
NOMBRE_BINARIO = "x13as_html"
PROCESOS_MAXIMOS = 4

# Spec que escribe seasonal 1.11.0 para seas(x) por defecto (x13_prepare + consist_spclist +
# deparse_spclist), verificado con print(m$spc) en R. Los print/save extra no cambian los números.
SPEC_POR_DEFECTO = """series{{
  title = "{nombre}"
  file = "{archivo}"
  format = "datevalue"
  period = 12
}}

transform{{
  function = auto
  print = aictransform
}}

seats{{
  noadmiss = yes
  save = (s10 s11 s12 s13 s16 s18)
}}

regression{{
  aictest = (td easter)
}}

outlier{{

}}

automdl{{
  print = bestfivemdl
}}

estimate{{
  save = (model estimates residuals)
}}

spectrum{{
  print = qs
}}"""

_SUFIJOS = ("s10", "s11", "s12", "s13", "s16", "s18", "saa", "rsd")


class X13NoDisponible(RuntimeError):
    """No hay un binario X-13 utilizable ni forma de bajarlo."""


def carpeta_cache() -> Path:
    base = os.environ.get("XDG_DATA_HOME") or Path.home() / ".local" / "share"
    return Path(base) / "seriesm" / "x13"


def _sha256(contenido: bytes) -> str:
    return hashlib.sha256(contenido).hexdigest()


def _ejecutable(ruta: Path) -> bool:
    return ruta.is_file() and os.access(ruta, os.X_OK)


def instalar(destino: Path | None = None, url: str = URL_TARBALL) -> Path:
    """Baja el tarball del Census, verifica su sha256 y deja el binario en ``destino`` (la caché)."""
    import requests
    destino = destino or carpeta_cache()
    try:
        respuesta = requests.get(url, timeout=(20, 120), headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64)"})
        respuesta.raise_for_status()
    except Exception as exc:
        raise X13NoDisponible(f"no se pudo bajar X-13 de {url}: {exc}") from exc
    if _sha256(respuesta.content) != SHA256_TARBALL:
        raise X13NoDisponible(f"el tarball de X-13 bajado de {url} no tiene el sha256 esperado ({SHA256_TARBALL})")
    with tarfile.open(fileobj=io.BytesIO(respuesta.content), mode="r:gz") as tar:
        miembro = tar.extractfile(MIEMBRO_TARBALL)
        if miembro is None:
            raise X13NoDisponible(f"el tarball de X-13 no trae {MIEMBRO_TARBALL}")
        binario = miembro.read()
    if _sha256(binario) != SHA256_BINARIO:
        raise X13NoDisponible("el binario X-13 del tarball no tiene el sha256 esperado")
    ruta = destino / NOMBRE_BINARIO
    escribir_ejecutable(binario, ruta)
    return ruta


def escribir_ejecutable(contenido: bytes, ruta: Path) -> None:
    """Deja ``contenido`` en ``ruta`` con permiso de ejecución, sin estados a medias.

    Escribe en un temporal de nombre único en la misma carpeta (dos instalaciones a la vez no se
    pisan) y lo renombra; si falla la escritura, el chmod o el renombre, borra el temporal.
    """
    ruta.parent.mkdir(parents=True, exist_ok=True)
    descriptor, nombre = tempfile.mkstemp(prefix=f".{ruta.name}.", suffix=".tmp", dir=ruta.parent)
    temporal = Path(nombre)
    try:
        with os.fdopen(descriptor, "wb") as archivo:
            archivo.write(contenido)
        temporal.chmod(0o755)
        temporal.replace(ruta)
    except BaseException:
        temporal.unlink(missing_ok=True)
        raise


def binario(descargar: bool = True) -> Path:
    """Ruta del ejecutable X-13 (ver el orden en el docstring del módulo)."""
    elegido = os.environ.get(VARIABLE_ENTORNO)
    if elegido:
        ruta = Path(elegido)
        if not _ejecutable(ruta):
            raise X13NoDisponible(f"{VARIABLE_ENTORNO}={elegido} no es un ejecutable")
        return ruta
    ruta = carpeta_cache() / NOMBRE_BINARIO
    if _ejecutable(ruta) and _sha256(ruta.read_bytes()) == SHA256_BINARIO:
        return ruta
    if not descargar:
        raise X13NoDisponible(f"falta el binario X-13 en {ruta} (o no es el build 61 esperado)")
    return instalar(ruta.parent)


def a_periodo_mensual(serie: pd.Series) -> pd.Series:
    """Índice mensual (PeriodIndex), sin los NA de los extremos (``na.omit``) y sin huecos."""
    indice = serie.index
    if isinstance(indice, pd.DatetimeIndex):
        indice = indice.to_period("M")
    elif not isinstance(indice, pd.PeriodIndex):
        indice = pd.PeriodIndex(indice, freq="M")
    salida = pd.Series(serie.to_numpy(dtype=float), index=indice, name=serie.name)
    if salida.dropna().empty:
        raise ValueError(f"la serie {serie.name!r} no tiene datos")
    salida = salida.loc[salida.first_valid_index():salida.last_valid_index()]
    if salida.isna().any():
        raise ValueError(f"la serie {serie.name!r} tiene huecos: seas() por defecto (na.omit) no la trataría igual")
    esperado = pd.period_range(salida.index[0], salida.index[-1], freq="M")
    if len(esperado) != len(salida) or not (esperado == salida.index).all():
        raise ValueError(f"la serie {serie.name!r} no es mensual continua")
    return salida


def escribir_datevalue(serie: pd.Series, archivo: Path) -> None:
    """Como ``write.table`` de seasonal: «año mes valor», 15 cifras significativas."""
    lineas = [f"{periodo.year} {periodo.month} {valor:.15g}" for periodo, valor in serie.items()]
    archivo.write_text("\n".join(lineas) + "\n")


def leer_serie_x13(archivo: Path) -> pd.Series:
    """Serie guardada por X-13: dos líneas de encabezado y «AAAAMM<tab>valor»."""
    periodos, valores = [], []
    for fila in archivo.read_text().splitlines()[2:]:
        if not fila.strip():
            continue
        fecha, valor = fila.split()
        periodos.append(pd.Period(year=int(fecha[:4]), month=int(fecha[4:]), freq="M"))
        valores.append(float(valor))
    return pd.Series(valores, index=pd.PeriodIndex(periodos, freq="M"))


def correr(serie: pd.Series, ejecutable: Path | None = None, spec: str = SPEC_POR_DEFECTO,
           conservar: Path | None = None) -> dict[str, pd.Series]:
    """Corre X-13 con ``spec`` y devuelve las series guardadas por sufijo (s10, s11…).

    ``conservar``: carpeta donde copiar todos los archivos de la corrida (diagnóstico, ``.mdl``).
    """
    ejecutable = ejecutable or binario()
    serie = a_periodo_mensual(serie)
    with tempfile.TemporaryDirectory(prefix="x13_") as carpeta:
        base = Path(carpeta) / "iofile"
        datos = base.with_suffix(".dta")
        escribir_datevalue(serie, datos)
        base.with_suffix(".spc").write_text(spec.format(nombre="iofile", archivo=datos) + "\n")
        proceso = subprocess.run([str(ejecutable), str(base), "-n", "-s"], cwd=carpeta,
                                 capture_output=True, text=True, timeout=300)
        if proceso.returncode != 0 or "ERROR" in proceso.stdout:
            errores = "".join(Path(f"{base}{sufijo}").read_text(errors="replace")
                              for sufijo in (".err", "_err.html") if Path(f"{base}{sufijo}").exists())
            raise RuntimeError(f"X-13 falló con {serie.name!r} (código {proceso.returncode}):\n"
                               f"{proceso.stdout}\n{errores[:4000]}")
        series = {archivo.suffix[1:]: leer_serie_x13(archivo)
                  for archivo in Path(carpeta).glob("iofile.*") if archivo.suffix[1:] in _SUFIJOS}
        modelo = Path(carpeta) / "iofile.mdl"
        series["mdl"] = modelo.read_text(errors="replace") if modelo.is_file() else ""
        if conservar is not None:
            destino = Path(conservar)
            destino.mkdir(parents=True, exist_ok=True)
            for archivo in Path(carpeta).iterdir():
                (destino / archivo.name).write_bytes(archivo.read_bytes())
    return series



def resumir_modelo(texto: str) -> str:
    """El modelo ARIMA y las variables de regresión (outliers incluidos) del ``.mdl`` de X-13, en una línea."""
    lineas = [linea.strip() for linea in texto.splitlines()]
    arima = next((lineas[i + 1] for i, linea in enumerate(lineas[:-1]) if linea.startswith("arima{model")), "")
    variables, dentro = [], False
    for linea in lineas:
        if linea.startswith("variables=("):
            dentro = True
            continue
        if dentro:
            if linea.startswith(")"):
                break
            variables += linea.split()
    return arima + (" + " + ", ".join(variables) if variables else "")

def desestacionalizar(serie: pd.Series, ejecutable: Path | None = None, conservar: Path | None = None,
                      modelos: dict | None = None) -> pd.Series:
    """Equivalente a ``final(seas(ts(x, frequency = 12)))``: la s11 de SEATS (saa si hubiera force).
    Con ``modelos``, anota ahí el modelo elegido (``resumir_modelo``) con el nombre de la serie."""
    series = correr(serie, ejecutable, conservar=conservar)
    if modelos is not None:
        modelos[serie.name] = resumir_modelo(series.pop("mdl", ""))
    final = series.get("saa", series.get("s11"))
    if final is None:
        raise RuntimeError(f"X-13 no produjo la serie desestacionalizada de {serie.name!r}")
    final.name = serie.name
    if isinstance(serie.index, pd.DatetimeIndex):
        final.index = final.index.to_timestamp()
    return final


def desestacionalizar_columnas(datos: pd.DataFrame, procesos: int = PROCESOS_MAXIMOS,
                               ejecutable: Path | None = None, modelos: dict | None = None) -> pd.DataFrame:
    """Desestacionaliza cada columna de ``datos`` (índice mensual), hasta ``procesos`` X-13 a la vez."""
    ejecutable = ejecutable or binario()
    procesos = max(1, min(procesos, PROCESOS_MAXIMOS, len(datos.columns)))
    with ThreadPoolExecutor(max_workers=procesos) as pool:
        resultados = list(pool.map(lambda columna: desestacionalizar(datos[columna], ejecutable, modelos=modelos),
                                   datos.columns))
    return pd.concat(resultados, axis=1)
