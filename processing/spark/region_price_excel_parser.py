"""Read prefecture-level indices from annual e-Stat XLS reports.

Parse one workbook in Python memory and return rows for the configured regions.
Artifact version selection, Spark schemas, DDS region IDs, and database writes
belong to the ETL job.
"""

from __future__ import annotations

import math
from pathlib import Path
import re
import struct
from typing import TypedDict
import unicodedata

import xlrd
from xlrd.compdoc import CompDocError

from processing.spark.jta_excel_parser import (
    REGIONS_PATH,
    load_region_codes_by_prefecture,
)


XLS_MAGIC = bytes.fromhex("D0CF11E0A1B11AE1")
TABLE_TITLE = (
    "Regional Difference Index of Consumer Prices by Ten Major Groups "
    "(All Japan = 100)"
)
INDEX_HEADERS = {
    "all_items_index": "All items",
    "all_items_less_rent_index": "All items, less rent",
    "food_index": "Food",
    "housing_index": "Housing",
    "fuel_light_water_index": "Fuel, light & water charges",
    "furniture_household_utensils_index": "Furniture & household utensils",
    "clothes_footwear_index": "Clothes & footwear",
    "medical_care_index": "Medical care",
    "transport_communication_index": "Transportation & communication",
    "education_index": "Education",
    "culture_recreation_index": "Culture & recreation",
    "miscellaneous_index": "Miscellaneous",
}


class RegionPriceRow(TypedDict):
    prefecture_code: int
    region_code: str
    year: int
    all_items_index: float
    all_items_less_rent_index: float
    food_index: float
    housing_index: float
    fuel_light_water_index: float
    furniture_household_utensils_index: float
    clothes_footwear_index: float
    medical_care_index: float
    transport_communication_index: float
    education_index: float
    culture_recreation_index: float
    miscellaneous_index: float


def _normalize_label(value: str) -> str:
    """Join English header fragments despite whitespace and printed hyphens."""

    return re.sub(r"[^a-z0-9]", "", unicodedata.normalize("NFKC", value).lower())


def _area_code(cell: xlrd.sheet.Cell) -> str | None:
    """Read a five-digit area code, including numeric Excel cells."""

    if cell.ctype == xlrd.XL_CELL_TEXT:
        value = unicodedata.normalize("NFKC", cell.value).strip()
        return value if re.fullmatch(r"[0-9]{5}", value) else None
    if cell.ctype == xlrd.XL_CELL_NUMBER:
        value = cell.value
        if math.isfinite(value) and value.is_integer() and 0 <= value <= 99999:
            return f"{int(value):05d}"
    return None


def _find_table(workbook: xlrd.book.Book) -> xlrd.sheet.Sheet:
    """Find one index sheet by its title rather than a changing sheet name."""

    title = _normalize_label(TABLE_TITLE)
    sheets = [
        sheet
        for sheet in workbook.sheets()
        if any(
            cell.ctype == xlrd.XL_CELL_TEXT
            and title in _normalize_label(cell.value)
            for row in range(sheet.nrows)
            for cell in sheet.row(row)
        )
    ]
    if len(sheets) != 1:
        raise ValueError(
            "Ожидался один лист Regional Difference Index, "
            f"найдено: {len(sheets)}"
        )
    return sheets[0]


def _find_japan_row(sheet: xlrd.sheet.Sheet) -> tuple[int, int]:
    """Locate the national row and its area-code column."""

    candidates = []
    for row in range(sheet.nrows):
        cells = sheet.row(row)
        if not any(
            cell.ctype == xlrd.XL_CELL_TEXT
            and cell.value.strip().casefold() == "japan"
            for cell in cells
        ):
            continue
        candidates.extend(
            (row, column)
            for column, cell in enumerate(cells)
            if _area_code(cell) == "00000"
        )
    if len(candidates) != 1:
        raise ValueError(f"{sheet.name}: не найдена единственная строка Japan с кодом 00000")
    return candidates[0]


def _find_index_columns(
    sheet: xlrd.sheet.Sheet,
    header_start: int,
    header_end: int,
) -> dict[str, int]:
    """Resolve the twelve indices from their multirow English headers."""

    headers = [
        _normalize_label("".join(
            sheet.cell_value(row, column)
            for row in range(header_start, header_end)
            if sheet.cell_type(row, column) == xlrd.XL_CELL_TEXT
        ))
        for column in range(sheet.ncols)
    ]
    columns = {}
    for field, label in INDEX_HEADERS.items():
        normalized_label = _normalize_label(label)
        candidates = [
            column
            for column, header in enumerate(headers)
            if header == normalized_label
        ]
        if len(candidates) != 1:
            raise ValueError(
                f"{sheet.name}: ожидался один столбец {label!r}, "
                f"найдено: {len(candidates)}"
            )
        columns[field] = candidates[0]
    return columns


def _find_header_start(sheet: xlrd.sheet.Sheet, header_end: int, year: int) -> int:
    """Validate the reference year and locate the headers that follow it."""

    years = set()
    header_start = 0
    for row in range(header_end):
        for cell in sheet.row(row):
            if cell.ctype != xlrd.XL_CELL_TEXT:
                continue
            value = re.sub(r"\s+", "", unicodedata.normalize("NFKC", cell.value))
            match = re.fullmatch(r"In([0-9]{4})|([0-9]{4})年", value)
            if match:
                years.add(int(match.group(1) or match.group(2)))
                header_start = row + 1
    if years != {year}:
        raise ValueError(
            f"{sheet.name}: год в заголовке {sorted(years)} "
            f"не соответствует году публикации {year}"
        )
    return header_start


def _index_value(cell: xlrd.sheet.Cell, context: str) -> float:
    """Reject missing, marked, non-finite, and non-positive index values."""

    if cell.ctype == xlrd.XL_CELL_NUMBER:
        value = float(cell.value)
    elif cell.ctype == xlrd.XL_CELL_TEXT:
        text = unicodedata.normalize("NFKC", cell.value).strip()
        if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text):
            raise ValueError(f"{context}: некорректный индекс {cell.value!r}")
        value = float(text)
    else:
        raise ValueError(f"{context}: некорректный индекс {cell.value!r}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{context}: индекс должен быть конечным положительным числом")
    return value


def parse_region_price_workbook(
    content: bytes,
    *,
    year: int,
    regions_path: Path = REGIONS_PATH,
) -> list[RegionPriceRow]:
    """Extract annual prefecture indices from an e-Stat EXCEL Report XLS.

    Validate the title, reference year, all twelve index columns, and all 47
    prefectures; return only the regions selected in the shared JSON config.
    National, district, and city rows are excluded using five-digit area codes:
    a prefecture has code PP000, where PP is between 01 and 47.

    Return one row per selected prefecture, sorted by prefecture_code. Values
    are floats with the source precision; no scoring or rounding is applied.
    The layouts of the 2024 and 2025 reports are supported through header lookup.
    """

    if isinstance(year, bool) or not isinstance(year, int) or not 2000 <= year <= 2100:
        raise ValueError(f"Некорректный год: {year!r}")
    if not isinstance(content, bytes) or not content.startswith(XLS_MAGIC):
        raise ValueError("Ожидался непустой Excel-файл в формате XLS")

    region_codes = load_region_codes_by_prefecture(path=regions_path)
    try:
        workbook = xlrd.open_workbook(file_contents=content, on_demand=True)
    except (xlrd.XLRDError, CompDocError, struct.error) as error:
        raise ValueError("Не удалось прочитать XLS индекса цен") from error

    try:
        sheet = _find_table(workbook)
        japan_row, code_column = _find_japan_row(sheet)
        header_start = _find_header_start(sheet, japan_row, year)
        columns = _find_index_columns(sheet, header_start, japan_row)

        seen: set[int] = set()
        result: list[RegionPriceRow] = []
        for row in range(japan_row + 1, sheet.nrows):
            code = _area_code(sheet.cell(row, code_column))
            if code is None or code == "00000" or not code.endswith("000"):
                continue
            prefecture_code = int(code[:2])
            if not 1 <= prefecture_code <= 47 or prefecture_code in seen:
                raise ValueError(
                    f"{sheet.name}, строка {row + 1}: "
                    f"неверный или повторяющийся код префектуры {code}"
                )
            seen.add(prefecture_code)
            indices = {
                field: _index_value(
                    sheet.cell(row, column),
                    f"{sheet.name}, строка {row + 1}, {field}",
                )
                for field, column in columns.items()
            }
            if prefecture_code in region_codes:
                result.append({
                    "prefecture_code": prefecture_code,
                    "region_code": region_codes[prefecture_code],
                    "year": year,
                    **indices,
                })
        if seen != set(range(1, 48)):
            raise ValueError(f"{sheet.name}: найдено {len(seen)} из 47 префектур")
        return sorted(result, key=lambda row: row["prefecture_code"])
    finally:
        workbook.release_resources()
