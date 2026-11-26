"""Exercise real in-memory XLS files without MinIO, PostgreSQL, or Spark."""

from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest

import xlwt

from processing.spark.region_price_excel_parser import parse_region_price_workbook


# Preserve the source's multirow English labels, including printed hyphens.
HEADERS = (
    ("All items",),
    ("All items,", "less", "rent"),
    ("Food",),
    ("Housing",),
    ("Fuel,", "light", " & water ", "charges"),
    ("Furniture ", "&", "household", "utensils"),
    ("Clothes & ", "footwear"),
    ("Medical", "care"),
    ("Transpor-", "tation & ", "communi-", "cation"),
    ("Education",),
    ("Culture & ", "recreation"),
    ("Miscella-", "neous"),
)


def workbook_bytes(
    *,
    year: int = 2024,
    row_offset: int = 0,
    column_offset: int = 0,
    prefecture_codes: list[int] | None = None,
    index_overrides: dict[tuple[int, int], object] | None = None,
    header_overrides: dict[int, tuple[str, ...]] | None = None,
    code_overrides: dict[int, object] | None = None,
    numeric_codes: bool = False,
    title: str | None = None,
    sheet_count: int = 1,
    japan_code: str = "00000",
    english_year: int | None = None,
) -> bytes:
    """Build representative index reports with shifts and source defects."""

    workbook = xlwt.Workbook()
    workbook.add_sheet("Notes").write(0, 0, "Unrelated sheet")
    for number in range(sheet_count):
        sheet = workbook.add_sheet(f"report-{number}")
        cells: dict[tuple[int, int], object] = {}
        cells[1, 7] = title if title is not None else (
            "Regional Difference Index of Consumer Prices by Ten Major Groups "
            "(All Japan = 100) - Japan, Districts, Prefectures, "
        )
        cells[6, 1] = f"{year}年"
        cells[6, 20] = f"In {year if english_year is None else english_year}"
        for index, fragments in enumerate(HEADERS):
            fragments = (header_overrides or {}).get(index, fragments)
            for row, text in enumerate(fragments, start=16 - len(fragments)):
                cells[row, 7 + index] = text
        cells[17, 1] = 0 if numeric_codes and japan_code == "00000" else japan_code
        cells[17, 20] = "Japan"
        for index in range(12):
            cells[17, 7 + index] = 100
        # District and city codes must never become prefecture observations.
        cells[18, 1] = "00011"
        cells[18, 20] = "Hokkaido-district"
        codes = list(range(1, 48)) if prefecture_codes is None else prefecture_codes
        for row, code in enumerate(codes, start=20):
            source_code = code * 1000 if numeric_codes else f"{code:02d}000"
            cells[row, 1] = (code_overrides or {}).get(code, source_code)
            cells[row, 3] = f"Prefecture {code}"
            for index in range(12):
                cells[row, 7 + index] = (index_overrides or {}).get(
                    (code, index), 90 + code / 10 + index,
                )
        city_row = 21 + len(codes)
        cells[city_row, 1] = "26100"
        cells[city_row, 20] = "Kyoto-shi"
        for index in range(12):
            cells[city_row, 7 + index] = "..."
        for (row, column), value in cells.items():
            sheet.write(row + row_offset, column + column_offset, value)
    stream = BytesIO()
    workbook.save(stream)
    return stream.getvalue()


class RegionPriceExcelParserTests(unittest.TestCase):
    def test_reads_all_twelve_indices_for_eight_prefectures(self) -> None:
        rows = parse_region_price_workbook(workbook_bytes(), year=2024)

        self.assertEqual(len(rows), 8)
        self.assertEqual(
            [row["prefecture_code"] for row in rows],
            [1, 13, 26, 27, 29, 34, 40, 47],
        )
        self.assertEqual(rows[1], {
            "prefecture_code": 13,
            "region_code": "JP-TOKYO",
            "year": 2024,
            "all_items_index": 91.3,
            "all_items_less_rent_index": 92.3,
            "food_index": 93.3,
            "housing_index": 94.3,
            "fuel_light_water_index": 95.3,
            "furniture_household_utensils_index": 96.3,
            "clothes_footwear_index": 97.3,
            "medical_care_index": 98.3,
            "transport_communication_index": 99.3,
            "education_index": 100.3,
            "culture_recreation_index": 101.3,
            "miscellaneous_index": 102.3,
        })

    def test_handles_2025_row_and_column_shift(self) -> None:
        rows = parse_region_price_workbook(
            workbook_bytes(year=2025, row_offset=3, column_offset=7), year=2025,
        )
        self.assertEqual(len(rows), 8)
        self.assertEqual(rows[1]["year"], 2025)
        self.assertEqual(rows[1]["food_index"], 93.3)

    def test_handles_numeric_area_codes_and_text_indices(self) -> None:
        rows = parse_region_price_workbook(
            workbook_bytes(numeric_codes=True, index_overrides={(13, 0): " １０４．０ "}),
            year=2024,
        )
        self.assertEqual(rows[1]["all_items_index"], 104.0)

    def test_sorts_selected_prefectures(self) -> None:
        rows = parse_region_price_workbook(
            workbook_bytes(prefecture_codes=list(range(47, 0, -1))), year=2024,
        )
        self.assertEqual([row["prefecture_code"] for row in rows], [1, 13, 26, 27, 29, 34, 40, 47])

    def test_selection_and_region_codes_come_from_config(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "regions.json"
            path.write_text(json.dumps([
                {"prefecture_code": 13, "region_code": "CUSTOM-TOKYO"},
                {"prefecture_code": 47, "region_code": "CUSTOM-OKINAWA"},
            ]), encoding="utf-8")
            rows = parse_region_price_workbook(workbook_bytes(), year=2024, regions_path=path)

        self.assertEqual([row["region_code"] for row in rows], ["CUSTOM-TOKYO", "CUSTOM-OKINAWA"])

    def test_rejects_invalid_config(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "regions.json"
            path.write_text("[]", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Справочник"):
                parse_region_price_workbook(workbook_bytes(), year=2024, regions_path=path)

    def test_rejects_missing_selected_or_unselected_prefecture(self) -> None:
        for missing in (2, 13):
            with self.subTest(missing=missing):
                content = workbook_bytes(prefecture_codes=[code for code in range(1, 48) if code != missing])
                with self.assertRaisesRegex(ValueError, "46 из 47"):
                    parse_region_price_workbook(content, year=2024)

    def test_rejects_duplicate_prefecture(self) -> None:
        with self.assertRaisesRegex(ValueError, "повторяющийся код"):
            parse_region_price_workbook(
                workbook_bytes(prefecture_codes=[*range(1, 48), 13]), year=2024,
            )

    def test_rejects_invalid_or_malformed_prefecture_code(self) -> None:
        for code in ("48000", "13bad", "1300"):
            with self.subTest(code=code):
                with self.assertRaises(ValueError):
                    parse_region_price_workbook(workbook_bytes(code_overrides={13: code}), year=2024)

    def test_rejects_marked_missing_or_invalid_indices_in_all_prefectures(self) -> None:
        values = (None, "", "...", "-", "x", True, 0, -1, float("nan"), float("inf"), "NaN", "1e2", "100*")
        for code in (2, 13):
            for value in values:
                with self.subTest(code=code, value=value):
                    with self.assertRaisesRegex(ValueError, "индекс"):
                        parse_region_price_workbook(
                            workbook_bytes(index_overrides={(code, 2): value}), year=2024,
                        )

    def test_rejects_missing_duplicate_or_unknown_index_column(self) -> None:
        for header in ((), ("All items",), ("Pet food",)):
            with self.subTest(header=header):
                with self.assertRaisesRegex(ValueError, "столбец"):
                    parse_region_price_workbook(workbook_bytes(header_overrides={2: header}), year=2024)

    def test_rejects_wrong_table(self) -> None:
        with self.assertRaisesRegex(ValueError, "один лист"):
            parse_region_price_workbook(workbook_bytes(title="Weights by ten major groups"), year=2024)

    def test_rejects_multiple_index_sheets(self) -> None:
        with self.assertRaisesRegex(ValueError, "найдено: 2"):
            parse_region_price_workbook(workbook_bytes(sheet_count=2), year=2024)

    def test_rejects_missing_japan_anchor(self) -> None:
        with self.assertRaisesRegex(ValueError, "Japan"):
            parse_region_price_workbook(workbook_bytes(japan_code="00001"), year=2024)

    def test_rejects_mismatching_reference_year(self) -> None:
        with self.assertRaisesRegex(ValueError, "год в заголовке"):
            parse_region_price_workbook(workbook_bytes(year=2024), year=2025)

    def test_rejects_inconsistent_bilingual_year_headers(self) -> None:
        with self.assertRaisesRegex(ValueError, "год в заголовке"):
            parse_region_price_workbook(workbook_bytes(english_year=2025), year=2024)

    def test_rejects_invalid_year_metadata(self) -> None:
        content = workbook_bytes()
        for year in (True, "2024", 2024.0, None, 1999, 2101):
            with self.subTest(year=year):
                with self.assertRaisesRegex(ValueError, "Некорректный год"):
                    parse_region_price_workbook(content, year=year)

    def test_rejects_non_xls_input(self) -> None:
        for content in (b"", b"<html>Error</html>", b"PK\x03\x04xlsx", None):
            with self.subTest(content=content):
                with self.assertRaisesRegex(ValueError, "формате XLS"):
                    parse_region_price_workbook(content, year=2024)

    def test_rejects_corrupt_xls(self) -> None:
        with self.assertRaisesRegex(ValueError, "прочитать XLS"):
            parse_region_price_workbook(bytes.fromhex("D0CF11E0A1B11AE1") + b"\0" * 512, year=2024)


if __name__ == "__main__":
    unittest.main()
