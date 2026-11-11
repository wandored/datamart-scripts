import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from openpyxl import load_workbook

from src import profit_and_loss_store_report as report


def pnl_data(rows):
    data = pd.DataFrame(
        rows, columns=["location", "week", "account_category", "amount"]
    )
    data["pnl_report_order"] = data["account_category"].map(
        {"Sales": 1, "Cost": 2, "Prior Only": 3}
    )
    data["percent_of_category"] = "Sales"
    return data


class ProfitAndLossStoreReportTests(unittest.TestCase):
    def test_cli_writes_combined_totals_and_preserves_location_reports(self):
        current = pnl_data([
            ("Store A", 1, "Sales", 100),
            ("Store A", 1, "Cost", 20),
            ("Store B", 1, "Sales", 300),
            ("Store B", 1, "Cost", 150),
            ("Store A", 2, "Sales", 200),
            ("Store A", 2, "Cost", 100),
            ("Store B", 2, "Sales", 400),
            ("Store B", 2, "Cost", 200),
        ])
        prior = pnl_data([
            ("Store A", 1, "Sales", 250),
            ("Store A", 1, "Cost", 50),
            ("Store C", 1, "Sales", 250),
            ("Store C", 1, "Cost", 100),
            ("Store C", 1, "Prior Only", 10),
        ])

        with tempfile.TemporaryDirectory() as directory:
            previous_dir = Path.cwd()
            try:
                os.chdir(directory)
                with (
                    patch("sys.argv", ["report", "-y", "2026", "-p", "3", "-w", "2"]),
                    patch.object(report, "get_pnl_data", side_effect=[current, prior]) as fetch,
                ):
                    report.main()
                self.assertEqual(
                    fetch.call_args_list,
                    [unittest.mock.call(2026, 3, 2), unittest.mock.call(2025, 3, 2)],
                )
                output = Path("output/reports/P3_2026")
                self.assertEqual(
                    {path.name for path in output.glob("*.xlsx")},
                    {"Store A.xlsx", "Store B.xlsx", "Store C.xlsx", "All Stores.xlsx"},
                )
                workbook = load_workbook(output / "All Stores.xlsx")
                sheet = workbook["P&L"]
                self.assertEqual(sheet["A1"].value, "All Stores")
                self.assertEqual(sheet.freeze_panes, "B5")
                headers = [cell.value for cell in sheet[4]]
                rows = {
                    values[0]: dict(zip(headers, values))
                    for values in sheet.iter_rows(min_row=5, values_only=True)
                }
                cost = rows["Cost"]
                self.assertEqual(cost["W1 $"], 170)
                self.assertAlmostEqual(cost["W1 %"], 170 / 400)
                self.assertEqual(cost["W2 $"], 300)
                self.assertAlmostEqual(cost["W2 %"], 300 / 600)
                self.assertEqual(cost["PTD $"], 470)
                self.assertAlmostEqual(cost["PTD %"], 470 / 1000)
                self.assertEqual(cost["PY PTD $"], 150)
                self.assertAlmostEqual(cost["PY PTD %"], 150 / 500)
                self.assertEqual(cost["PTD Var $"], 320)
                self.assertAlmostEqual(cost["PTD Var %"], 320 / 150)
                self.assertEqual(rows["Prior Only"]["PTD $"], 0)
                self.assertEqual(rows["Prior Only"]["PY PTD $"], 10)
                workbook.close()

                workbook = load_workbook(output / "Store A.xlsx")
                sheet = workbook["P&L"]
                self.assertEqual(sheet["A1"].value, "Store A")
                self.assertEqual(sheet["F6"].value, 120)
                self.assertAlmostEqual(sheet["G6"].value, 120 / 300)
                workbook.close()
            finally:
                os.chdir(previous_dir)


if __name__ == "__main__":
    unittest.main()
