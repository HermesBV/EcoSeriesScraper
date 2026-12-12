"""Actualiza el inventario maestro en un libro separado de la base de datos."""

from __future__ import annotations

from pathlib import Path
import re
import time

import pandas as pd
from openpyxl import load_workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

if __package__:
    from .agrupaciones import completar_agrupaciones
    from .metadata_series import mejorar_metadatos
    from .taxonomia import aplicar as aplicar_taxonomia
    from .temas import normalizar_tema, unificar_tema_reservas
else:
    from agrupaciones import completar_agrupaciones
    from metadata_series import mejorar_metadatos
    from taxonomia import aplicar as aplicar_taxonomia
    from temas import normalizar_tema, unificar_tema_reservas


ROOT = Path(__file__).resolve().parents[1]
DB_FILE = ROOT / "BD.xlsx"
INDEX_FILE = ROOT / "IndiceSeries.xlsx"
TEMP_FILE = ROOT / ".IndiceSeries.tmp.xlsx"
CODE_SHEETS = {
    "Referencia_Codigos", "Parentesco_Codigos", "Introduccion_Codigos",
    "Mapa_Tematico", "Referencias",
}
INVENTORY_COLUMNS = [
    "ID", "Código fuente", "Nombre serie", "Nombre fuente", "Variable", "Unidad", "Valoración", "Descripción",
    "Frecuencia", "Pestaña BD", "Columna BD", "Archivo origen", "Grupo de hojas",
    "Hoja origen", "Grupo de series 1", "Grupo de series 2",
    "Origen", "Fuente", "Catálogo ID", "Dataset ID", "Distribución ID",
    "Título dataset", "Tema dataset", "Responsable dataset", "Fuente de valores",
    "Fecha inicio", "Fecha fin", "Estado", "Institución", "Área",
    "Subárea 1", "Subárea 2", "Subárea 3", "Tema", "Desde", "Hasta", "Clasificación",
    # Árbol de temas, origen y dimensiones (``tools/taxonomia``) y «al día» (calendario).
    "Subtema", "Organismo productor", "Canal", "Transformación", "Tipo de medida", "Ajuste",
    "Base de precios", "Moneda", "Escala", "Base del índice", "Nivel geográfico", "Geografía", "Al día",
    # Repositorios (``tools/taxonomia/repositorios.py``): los calcula el final de la corrida.
    "Clave de concepto", "Repositorios", "Preferida",
]
REPOSITORIO_COLUMNS = ["Clave de concepto", "Repositorios", "Preferida"]
CLASSIFICATION_COLUMNS = ["Institución", "Área", "Subárea 1", "Subárea 2", "Subárea 3", "Tema"]


def _normalizar_valoracion(
    valor: object, unidad: object, codigo_fuente: object = None,
    dataset_id: object = None, distribucion_id: object = None,
) -> str:
    """Separa ausencia de dato de magnitudes sin valoración nominal/real."""
    actual = str(valor).strip() if pd.notna(valor) else ""
    if actual and actual not in {"No aplica / no informado", "No informado"}:
        return actual
    texto = str(unidad).casefold().strip() if pd.notna(unidad) else ""
    if str(codigo_fuente).strip() == "datos.gob.ar":
        # Canastas: datos.gob.ar/dataset/sspm_444 y datasets 445/446.
        # Rubros: datos.gob.ar/dataset/sspm_458/archivo/sspm_458.1.
        if str(dataset_id).strip() in {"444", "445", "446"} and texto == "pesos":
            return "Precios corrientes"
        if str(distribucion_id).strip() == "458.1" and texto == "pesos":
            return "Precios corrientes"
    monetaria = ("peso", "dólar", "dolar", "usd", "ars", "moneda", "$", "u$s")
    if any(marca in texto for marca in monetaria):
        return "No informado"
    if re.fullmatch(r"(?:19|20)\d{2}\s*=\s*100", texto):
        return "No aplica"
    sin_valoracion = (
        "%", "porcentaje", "variación porcentual", "índice", "indice",
        "tonelada", "personas", "hogares", "unidades", "prestaciones",
        "metros cúbicos", "m3", "gwh", "días", "dias", "años", "tasas",
    )
    return "No aplica" if any(marca in texto for marca in sin_valoracion) else "No informado"


def _load_current_inventory() -> pd.DataFrame:
    from tools import lote
    if lote.activo() and lote.actual().inventario is not None:
        return lote.actual().inventario.copy()
    source = INDEX_FILE if INDEX_FILE.is_file() else DB_FILE
    with pd.ExcelFile(source) as book:
        if "Codificacion" not in book.sheet_names:
            return pd.DataFrame(columns=INVENTORY_COLUMNS)
        data = pd.read_excel(book, sheet_name="Codificacion", dtype=object)
    return data if "ID" in data.columns else pd.DataFrame(columns=INVENTORY_COLUMNS)


def cargar_indice() -> pd.DataFrame:
    return _load_current_inventory()


def _normalize_inventory(inventory: pd.DataFrame, current: pd.DataFrame | None = None) -> pd.DataFrame:
    result = inventory.copy()
    if "ID origen" in result:
        result["ID"] = result["ID origen"]
        result = result.drop(columns=["ID origen"])
    if "ID" not in result:
        raise ValueError("El inventario no contiene 'ID'")
    if "Unidad" not in result and "Unidades" in result:
        result = result.rename(columns={"Unidades": "Unidad"})
    if "Código fuente" not in result:
        result["Código fuente"] = "datos.gob.ar"
    result["ID"] = result["ID"].astype(str).str.strip()
    result["Código fuente"] = result["Código fuente"].astype(str).str.strip()
    result = result[result["ID"].ne("") & result["ID"].ne("nan")]
    result = result.drop_duplicates(["Código fuente", "ID"], keep="last")
    for column in INVENTORY_COLUMNS:
        if column not in result:
            result[column] = None
    result["Valoración"] = [
        _normalizar_valoracion(valor, unidad, codigo, dataset, distribucion)
        for valor, unidad, codigo, dataset, distribucion in zip(
            result["Valoración"], result["Unidad"], result["Código fuente"],
            result["Dataset ID"], result["Distribución ID"],
        )
    ]

    if current is not None and not current.empty:
        previous = current.copy()
        if "Unidad" not in previous and "Unidades" in previous:
            previous = previous.rename(columns={"Unidades": "Unidad"})
        for column in INVENTORY_COLUMNS:
            if column not in previous:
                previous[column] = None
        keys = ["Código fuente", "ID"]
        for frame in (result, previous):
            frame["Código fuente"] = frame["Código fuente"].fillna("").astype(str).str.strip()
            frame["ID"] = frame["ID"].fillna("").astype(str).str.strip()
        exact = previous[keys + CLASSIFICATION_COLUMNS].drop_duplicates(keys, keep="last")
        result = result.merge(exact, on=keys, how="left", suffixes=("", "_previo"), sort=False)
        for column in CLASSIFICATION_COLUMNS:
            prior = result[f"{column}_previo"]
            empty = result[column].isna() | result[column].astype(str).str.strip().eq("")
            result.loc[empty, column] = prior.loc[empty]
            result = result.drop(columns=[f"{column}_previo"])

        # Los repositorios comparan valores y se recalculan al final de la corrida: mientras
        # tanto, cada serie conserva lo que tenía (nunca se heredan por dataset).
        repos = previous[keys + REPOSITORIO_COLUMNS].drop_duplicates(keys, keep="last")
        result = result.merge(repos, on=keys, how="left", suffixes=("", "_previo"), sort=False)
        for column in REPOSITORIO_COLUMNS:
            empty = result[column].isna() | result[column].astype(str).str.strip().eq("")
            result.loc[empty, column] = result.loc[empty, f"{column}_previo"]
            result = result.drop(columns=[f"{column}_previo"])

        dataset_keys = ["Código fuente", "Archivo origen", "Tema dataset", "Título dataset"]
        mapped = previous.groupby(dataset_keys, dropna=False)[CLASSIFICATION_COLUMNS].agg(
            lambda values: next((value for value in values if pd.notna(value) and str(value).strip()), None)
        ).reset_index()
        result = result.merge(mapped, on=dataset_keys, how="left", suffixes=("", "_dataset"), sort=False)
        for column in CLASSIFICATION_COLUMNS:
            inherited = result[f"{column}_dataset"]
            empty = result[column].isna() | result[column].astype(str).str.strip().eq("")
            result.loc[empty, column] = inherited.loc[empty]
            result = result.drop(columns=[f"{column}_dataset"])

    # El apéndice 4 deja sin clasificación las primeras hojas de los capítulos
    # 4.8 y 4.9, aunque sus hojas vecinas sí indican la sección correspondiente.
    appendix = result["Código fuente"].eq("datos.gob.ar") & result["Archivo origen"].eq("precios.xlsx")
    for source_sheet, subarea, theme in (
        ("4.8.1", "Dinero y Bancos", "Moneda y sistema financiero"),
        ("4.9.1", "Sector Externo", "Sector externo"),
        ("4.9.2", "Sector Externo", "Sector externo"),
        ("4.9.3", "Sector Externo", "Sector externo"),
    ):
        matching = appendix & result["Hoja origen"].astype(str).str.strip().eq(source_sheet)
        missing_subarea = result["Subárea 1"].isna() | result["Subárea 1"].astype(str).str.strip().eq("")
        result.loc[matching & missing_subarea, "Subárea 1"] = subarea
        missing_theme = result["Tema"].isna() | result["Tema"].astype(str).str.strip().isin(("", "Sin clasificar"))
        result.loc[matching & missing_theme, "Tema"] = theme

    # El RIPTE de datos.gob.ar (empleo_ingresos.xlsx, hoja «RIPTE») venía sin institución. Lo elabora la
    # Subsecretaría de Seguridad Social del Ministerio de Capital Humano (argentina.gob.ar/trabajo/
    # seguridadsocial/ripte), igual que el RIPTE de mch-ripte.
    ripte = (result["Código fuente"].eq("datos.gob.ar") & result["Archivo origen"].eq("empleo_ingresos.xlsx")
             & result["Hoja origen"].astype(str).str.strip().eq("RIPTE"))
    sin_institucion = result["Institución"].isna() | result["Institución"].astype(str).str.strip().isin(("", "Sin clasificar"))
    result.loc[ripte & sin_institucion, "Institución"] = "Ministerio de Capital Humano"

    public_finance = result["Código fuente"].eq("datos.gob.ar") & result["Archivo origen"].eq("finanzas_publicas.xlsx")
    for source_sheet, subarea, detail in (
        ("AUH-AUE", "Finanzas Públicas", "Política de Ingresos. Asignación Universal Por Hijo para la Protección Social y por Embarazo."),
        ("RECA_HISTORICA", "Finanzas Públicas", "Recursos tributarios totales y por tributo"),
        ("SPA_Dev_93", "Sector Público", "Base Devengado"),
    ):
        matching = public_finance & result["Hoja origen"].astype(str).str.strip().eq(source_sheet)
        for column, value in (("Subárea 1", subarea), ("Subárea 2", detail)):
            empty = result[column].isna() | result[column].astype(str).str.strip().eq("")
            result.loc[matching & empty, column] = value
        empty_theme = result["Tema"].isna() | result["Tema"].astype(str).str.strip().isin(("", "Sin clasificar"))
        result.loc[matching & empty_theme, "Tema"] = "Finanzas públicas"

    def format_period(value, frequency):
        date = pd.to_datetime(value, errors="coerce")
        if pd.isna(date):
            return None
        frequency = str(frequency).strip()
        if frequency == "A":
            return date.strftime("%Y")
        if frequency == "S":
            return f"{date.year:04d}-{1 if date.month <= 6 else 7:02d}"
        if frequency == "T":
            return f"{date.year:04d}-{((date.month - 1) // 3) * 3 + 1:02d}"
        if frequency == "M":
            return date.strftime("%Y-%m")
        return date.strftime("%Y-%m-%d")

    result["Desde"] = [format_period(value, freq) for value, freq in zip(result["Fecha inicio"], result["Frecuencia"])]
    result["Hasta"] = [format_period(value, freq) for value, freq in zip(result["Fecha fin"], result["Frecuencia"])]
    # «Nombre fuente» guarda el título tal como lo entrega cada fuente. Un scraper que
    # corre trae el título vigente en «Nombre serie»; las series que no se volvieron a
    # leer conservan el que ya tenían registrado.
    sin_registro = result["Nombre fuente"].isna() | result["Nombre fuente"].astype(str).str.strip().eq("")
    result["Nombre fuente"] = result["Nombre fuente"].astype(object)
    result.loc[sin_registro, "Nombre fuente"] = result.loc[sin_registro, "Nombre serie"]
    result = mejorar_metadatos(result)
    result["Tema"] = result["Tema"].map(normalizar_tema)
    result = unificar_tema_reservas(result)
    result = completar_agrupaciones(result)
    # La taxonomía va al final: fija tema, niveles y nombre de las series con regla.
    result = aplicar_taxonomia(result)
    result["Al día"] = al_dia(result)
    return result[INVENTORY_COLUMNS].sort_values(
        ["Archivo origen", "Hoja origen", "ID"], na_position="last"
    )


def al_dia(inventario: pd.DataFrame, hoy: pd.Timestamp | None = None,
           publicados: dict[tuple[str, str], pd.Timestamp] | None = None) -> list[str]:
    """«Sí» si la serie tiene el último período publicado o, sin calendario, si su último dato no
    supera el rezago normal de su fuente y frecuencia (tolerancias de ``tools/calendario``).

    ``publicados``: (código fuente, frecuencia) -> último período difundido, de
    ``calendario/estado.json`` (la corrida anterior); por omisión se lee de ahí.
    """
    try:
        from .calendario import TOLERANCIA, TOLERANCIA_CODIGO
    except ImportError:  # suelto, como script
        from calendario import TOLERANCIA, TOLERANCIA_CODIGO
    hoy = (hoy or pd.Timestamp.now()).normalize()
    if publicados is None:
        publicados = periodos_publicados()
    fines = pd.to_datetime(inventario["Fecha fin"], errors="coerce")
    resultado = []
    for codigo, frecuencia, fin in zip(inventario["Código fuente"], inventario["Frecuencia"], fines):
        if pd.isna(fin):
            resultado.append("No")
            continue
        frecuencia = str(frecuencia).strip()
        publicado = publicados.get((str(codigo), frecuencia))
        if publicado is not None and fin >= publicado:
            resultado.append("Sí")
            continue
        tolerancia = TOLERANCIA_CODIGO.get((str(codigo), frecuencia), TOLERANCIA.get(frecuencia, 75))
        resultado.append("Sí" if (hoy - fin).days <= tolerancia else "No")
    return resultado


def periodos_publicados(ruta: Path | None = None) -> dict[tuple[str, str], pd.Timestamp]:
    """Último período que difundió cada fuente según su calendario (``calendario/estado.json``)."""
    import json
    ruta = ruta or Path(__file__).resolve().parents[1] / "calendario" / "estado.json"
    try:
        fuentes = json.loads(ruta.read_text(encoding="utf-8")).get("fuentes", [])
    except (OSError, ValueError):
        return {}
    publicados = {}
    for fila in fuentes:
        periodo = (fila.get("publicado") or {}).get("periodo")
        if fila.get("metodo") == "calendario" and periodo:
            publicados[(str(fila.get("codigo")), str(fila.get("frecuencia")))] = pd.Timestamp(periodo)
    return publicados


def _conservar_rangos_historicos(data: pd.DataFrame, current: pd.DataFrame) -> pd.DataFrame:
    """Mantiene en el inventario las fechas ya registradas para la misma serie."""
    claves = ["Código fuente", "ID", "Pestaña BD", "Columna BD"]
    fechas = ["Fecha inicio", "Fecha fin"]
    if not all(col in data and col in current for col in claves + fechas):
        return data
    previo = current[claves + fechas].drop_duplicates(claves, keep="last")
    resultado = data.merge(previo, on=claves, how="left", suffixes=("", "_anterior"), sort=False)
    for columna, funcion in (("Fecha inicio", "min"), ("Fecha fin", "max")):
        ambas = pd.concat(
            [pd.to_datetime(resultado[columna], errors="coerce"),
             pd.to_datetime(resultado[f"{columna}_anterior"], errors="coerce")],
            axis=1,
        )
        resultado[columna] = getattr(ambas, funcion)(axis=1)
    resultado = resultado.drop(columns=[f"{columna}_anterior" for columna in fechas])
    return resultado


def _write_inventory(sheet, inventory: pd.DataFrame) -> None:
    header_fill = PatternFill("solid", fgColor="1F4E78")
    for column, name in enumerate(INVENTORY_COLUMNS, 1):
        cell = sheet.cell(1, column, name)
        cell.fill = header_fill
        cell.font = Font(color="FFFFFF", bold=True)
        cell.alignment = Alignment(horizontal="center")
    for row_number, row in enumerate(inventory.itertuples(index=False, name=None), 2):
        for column, value in enumerate(row, 1):
            sheet.cell(row_number, column, None if pd.isna(value) else value)
        for column in (INVENTORY_COLUMNS.index("Fecha inicio") + 1,
                       INVENTORY_COLUMNS.index("Fecha fin") + 1):
            if sheet.cell(row_number, column).value is not None:
                sheet.cell(row_number, column).number_format = "yyyy-mm-dd"
    if len(inventory):
        table = Table(
            displayName="TablaInventarioSeries",
            ref=f"A1:{get_column_letter(len(INVENTORY_COLUMNS))}{len(inventory) + 1}",
        )
        table.tableStyleInfo = TableStyleInfo(name="TableStyleMedium2", showRowStripes=True)
        sheet.add_table(table)
    sheet.freeze_panes = "A2"
    for column in range(1, len(INVENTORY_COLUMNS) + 1):
        sheet.column_dimensions[get_column_letter(column)].width = 22

def _hojas_vigentes() -> set[str]:
    """Pestañas que tendrá BD.xlsx tras el guardado en curso (lote incluido)."""
    from tools import lote
    hojas: set[str] = set()
    if DB_FILE.is_file():
        with pd.ExcelFile(DB_FILE) as book:
            hojas = set(book.sheet_names)
    if lote.activo():
        hojas |= set(lote.actual().hojas)  # las obsoletas no se borran: siguen vigentes
    return hojas


def _discontinuadas(current: pd.DataFrame, data: pd.DataFrame, managed_codes: set[str]) -> pd.DataFrame:
    """Series de los códigos administrados que la fuente dejó de publicar.

    Sus datos siguen en BD.xlsx (el guardado conserva las columnas ajenas a la
    entrega nueva), así que se mantienen en el índice con Estado DISCONTINUADA
    mientras exista su pestaña. Si vuelven a publicarse, la entrega las repone.
    """
    if "ID" not in current or "ID" not in data:
        return pd.DataFrame(columns=current.columns)
    propias = current[current["Código fuente"].astype(str).isin(managed_codes)]
    claves_nuevas = set(zip(data["Código fuente"].astype(str), data["ID"].astype(str)))
    perdidas = propias[[
        (codigo, identificador) not in claves_nuevas
        for codigo, identificador in zip(propias["Código fuente"].astype(str), propias["ID"].astype(str))
    ]].copy()
    if perdidas.empty:
        return perdidas
    perdidas = perdidas[perdidas["Pestaña BD"].astype(str).isin(_hojas_vigentes())]
    perdidas["Estado"] = "DISCONTINUADA"
    return perdidas


def generar(inventory: pd.DataFrame | None = None) -> None:
    current = _load_current_inventory()
    if inventory is None:
        data = current
    else:
        data = inventory.copy()
        # Un scraper que entrega su inventario completo administra sólo los códigos
        # presentes en él; las fuentes incorporadas por otros módulos se preservan.
        managed_codes = set(data.get("Código fuente", pd.Series(dtype=str)).dropna().astype(str))
        if managed_codes and "Código fuente" in current:
            foreign = current[~current["Código fuente"].astype(str).isin(managed_codes)]
            data = pd.concat([foreign, data, _discontinuadas(current, data, managed_codes)], ignore_index=True)
    if "Pestaña BD" in data:
        data = data[data["Pestaña BD"].ne("Comunicaciones BCRA")]
    data = _conservar_rangos_historicos(data, current)
    data = _normalize_inventory(data, current)
    from tools import lote
    if lote.activo():
        # Dentro del lote el inventario queda en memoria y se escribe al final.
        lote.actual().inventario = data
        return
    escribir_indice(data)


def escribir_indice(data: pd.DataFrame) -> None:
    """Escribe ``Codificacion`` en ``IndiceSeries.xlsx`` de forma atómica y validada."""
    # Libro nuevo cada vez: el índice tiene una sola hoja, y cargar el anterior
    # sólo para borrarla gastaba memoria que el servidor no tiene.
    from openpyxl import Workbook
    book = Workbook()
    sheet = book.active
    sheet.title = "Codificacion"
    _write_inventory(sheet, data)
    # La serie operativa de Heymann queda junto al inventario, no perdida al
    # final de una base con cientos de pestañas.

    try:
        book.save(TEMP_FILE)
        book.close()
        check = pd.read_excel(TEMP_FILE, sheet_name="Codificacion")
        if len(check) != len(data) or check.duplicated(["Código fuente", "ID"]).any():
            raise ValueError("La validación del inventario guardado falló")
        # En Windows un lector de la web puede mantener abierto el índice unos
        # segundos; reintentar el reemplazo atómico evita perder la actualización.
        for attempt in range(8):
            try:
                TEMP_FILE.replace(INDEX_FILE)
                break
            except PermissionError:
                if attempt == 7:
                    raise
                time.sleep(min(attempt + 1, 5))
    finally:
        TEMP_FILE.unlink(missing_ok=True)


def separar_indice_de_bd() -> None:
    if not INDEX_FILE.is_file() or not DB_FILE.is_file():
        return
    book = load_workbook(DB_FILE)
    if "Codificacion" not in book.sheetnames:
        book.close()
        return
    del book["Codificacion"]
    temporal = DB_FILE.with_name(".BD_sin_indice.tmp.xlsx")
    try:
        book.save(temporal)
        book.close()
        temporal.replace(DB_FILE)
    finally:
        book.close()
        temporal.unlink(missing_ok=True)


if __name__ == "__main__":
    generar()
    separar_indice_de_bd()
