import csv
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from uuid import UUID

from db_utils.r365_csv_importers import (
    INGREDIENT_COLUMNS, MENU_ITEM_COLUMNS, POS_ITEM_COLUMNS, RECIPE_COLUMNS,
    get_ingredients_csv, get_menu_items_csv, get_pos_items_csv, get_recipe_items_csv,
)


class ExportDatetimeTests(unittest.TestCase):
    adapters = (
        (RECIPE_COLUMNS, get_recipe_items_csv, {"ID": str(UUID(int=1))}),
        (INGREDIENT_COLUMNS, get_ingredients_csv,
         {"Recipe": "Recipe", "Item": "Item", "UofM": "Each"}),
        (MENU_ITEM_COLUMNS, get_menu_items_csv, {"Id": str(UUID(int=1))}),
        (POS_ITEM_COLUMNS, get_pos_items_csv,
         {"Id": str(UUID(int=1)), "PosItemId": "123"}),
    )

    def load(self, columns, adapter, row):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        path = Path(directory) / "export.csv"
        with path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            writer.writerow(row)
        return adapter(path).iloc[0]

    def test_all_exports_parse_times_and_preserve_database_nulls(self):
        for columns, adapter, keys in self.adapters:
            for value, expected in (
                ("01/02/2026 12:00:01 AM", datetime(2026, 1, 2, 0, 0, 1)),
                ("10/28/2026 01:40:23 PM", datetime(2026, 10, 28, 13, 40, 23)),
                (" 10/28/2026 12:00 PM ", datetime(2026, 10, 28, 12)),
                ("", None), ("   ", None),
            ):
                with self.subTest(adapter=adapter.__name__, value=value):
                    row = dict(keys)
                    row.update({header: value for header, target in columns.items()
                                if target in ("created_on", "modified_on")})
                    result = self.load(columns, adapter, row)
                    for column in ("created_on", "modified_on"):
                        if expected is None:
                            self.assertIsNone(result[column])
                        else:
                            self.assertIs(type(result[column]), datetime)
                            self.assertEqual(result[column], expected)
                            self.assertIsNone(result[column].tzinfo)

    def test_invalid_dates_reject_each_export(self):
        for columns, adapter, keys in self.adapters:
            for column in ("created_on", "modified_on"):
                header = next(key for key, target in columns.items() if target == column)
                for value in ("02/30/2026 01:00:00 PM", "not a date"):
                    with self.subTest(adapter=adapter.__name__, column=column, value=value):
                        with self.assertRaisesRegex(ValueError, f"invalid datetime in {column}"):
                            self.load(columns, adapter, dict(keys, **{header: value}))
