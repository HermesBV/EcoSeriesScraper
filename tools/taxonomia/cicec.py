"""Reglas de los índices compuestos del ciclo económico del CICEc (``cicec``).

    Ciclo económico
    ├── Indicadores compuestos
    │   ├── ICA-ARG                        nivel, var. % mensual, var. % interanual
    │   └── ILA-ARG                        nivel, var. % mensual, var. % interanual
    ├── Índices de difusión
    │   └── Índice de difusión del ciclo   Series coincidentes (ICA-ARG) | Series líderes (ILA-ARG)
    └── Cronología
        └── Cronología del ciclo económico Recesiones (ICA-ARG)

Los nombres llevan la sigla, que es como se los conoce y como los citan los informes del CICEc. Los
índices y sus difusiones salen de componentes desestacionalizados (``INDICADORES_DESESTACIONALIZADOS``
de ``dimensiones.py``); la medida no va en el nombre porque no hay otra versión. El ICA-ARG no es el
EMAE (es un índice compuesto, no un agregado de valor agregado): no comparten nombre ni repositorio.
"""

from __future__ import annotations

from . import Clasificacion, Serie

FUENTE = "cicec"
TEMA = "Ciclo económico"
ICA = "ICA-ARG"
ILA = "ILA-ARG"
DIFUSION = "Índice de difusión del ciclo"
CRONOLOGIA = "Cronología del ciclo económico"

_NOMBRE = {ICA: "Índice coincidente de actividad económica", ILA: "Índice líder de actividad económica"}
_MEDIDA = {"": "", "-var-m": "var. % mensual", "-var-ia": "var. % interanual"}

# Variable -> clasificación.
_REGLAS: dict[str, Clasificacion] = {}
for _sigla in (ICA, ILA):
    _prefijo = _sigla.lower()
    for _sufijo, _medida in _MEDIDA.items():
        _nombre = f"{_NOMBRE[_sigla]} ({_sigla}{', ' + _medida if _medida else ''})"
        _REGLAS[_prefijo + _sufijo] = Clasificacion(tema=TEMA, indicador=_sigla, nombre=_nombre)
_REGLAS["ica-arg-difusion"] = Clasificacion(tema=TEMA, indicador=DIFUSION, cobertura="Series coincidentes (ICA-ARG)",
                                            nombre="Índice de difusión de series coincidentes (ICA-ARG)")
_REGLAS["ila-arg-difusion"] = Clasificacion(tema=TEMA, indicador=DIFUSION, cobertura="Series líderes (ILA-ARG)",
                                            nombre="Índice de difusión de series líderes (ILA-ARG)")
_REGLAS["ica-arg-recesion"] = Clasificacion(tema=TEMA, indicador=CRONOLOGIA, nombre="Recesiones según el ICA-ARG")


def clasificar(serie: Serie) -> Clasificacion | None:
    if serie.fuente != FUENTE:
        return None
    return _REGLAS.get(serie.variable)
