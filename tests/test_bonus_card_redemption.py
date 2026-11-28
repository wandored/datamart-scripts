import csv
import tempfile
import unittest
from pathlib import Path

from openpyxl import load_workbook

from src import bonus_card_redemption as report


def export(directory, kind, name, rows):
    suffix = "Accrued" if kind == "Accrual" else "Redeemed"
    path = directory / f"LoyaltyReward{kind}DetailReport-{name}.csv"
    with path.open("w", newline="", encoding="utf-8-sig") as stream:
        writer = csv.writer(stream)
        writer.writerow(["Report metadata"])
        writer.writerow(report.IDENTIFIERS + [f"Holiday Bonus {suffix}"])
        writer.writerows(rows)
    return path


class BonusCardRedemptionTests(unittest.TestCase):
    def test_overlapping_exports_preserve_repeated_rows_within_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = ["1", "Store A", "2024-12-01 12:00", "001", "Activate", "10.00"]
            export(root, "Accrual", "original", [row, row])
            nested = root / "accrual"
            nested.mkdir()
            export(nested, "Accrual", "overlap", [row, row])
            data, audit = report.load_exports(root, "Accrual")
            self.assertEqual(len(data), 2)
            self.assertEqual(data["Cents"].sum(), 2000)
            self.assertEqual(sum(r["Overlapping Rows Skipped"] for r in audit), 2)
            self.assertEqual(report.metrics(data)["Accrued Units"], 1)

    def test_workbook_totals_reversals_expiration_and_cross_store_cards(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            export(root, "Accrual", "2024", [
                ["1", "Store A", "2024-12-01 12:00", "001", "Activate", "10.00"],
                ["1", "Store A", "2024-12-01 12:01", "001", "Admin Adjustment", "10.00"],
                ["2", "Store B", "2024-12-01 12:00", "002", "Activate", "80.00"],
            ])
            export(root, "Redemption", "2025", [
                ["1", "Store A", "2025-01-01 12:00", "001", "Accrual / Redemption", "10.00"],
                ["2", "Store B", "2025-01-01 12:01", "001", "Accrual / Redemption", "5.00"],
                ["2", "Store B", "2025-01-01 12:02", "002", "Accrual / Redemption", "20.00"],
                ["2", "Store B", "2025-01-01 12:03", "002", "Reverse", "-20.00"],
                ["2", "Store B", "2025-01-01 12:04", "002", "Campaign Expiration", "60.00"],
                ["2", "Store B", "2025-01-01 12:05", "002", "Rule Adjustment", "2.00"],
                ["3", "Store C", "2025-01-01 12:00", "003", "Accrual / Redemption", "5.00"],
            ])
            output = root / "out" / "report.xlsx"
            report.write_report(root, output)
            workbook = load_workbook(output)
            sheet = workbook["By Year"]
            values = list(sheet.values)
            rows = {r[3]: dict(zip(values[0], r)) for r in values[1:]}
            total = rows["Total"]
            self.assertEqual(total["Accrual Year"], 2024)
            self.assertEqual(total["Redemption Year"], 2025)
            self.assertEqual(total["Accrued Units"], 2)
            self.assertEqual(total["Redeemed Units"], 1)
            self.assertEqual(total["Redeemed Value"], 15)
            self.assertEqual(total["Value Redeemed %"], 0.15)
            self.assertEqual(total["Units Redeemed %"], 0.5)
            self.assertEqual(total["Unknown Accrual Date Units"], 1)
            self.assertEqual(total["Unknown Accrual Date Value"], 5)
            self.assertEqual(total["Expired Value"], 60)
            self.assertEqual(total["Adjustment Value"], 2)
            self.assertEqual(rows["Store B"]["Redeemed Units"], 1)
            self.assertIsNone(rows["Store C"]["Value Redeemed %"])
            self.assertEqual(sheet["J2"].number_format, "0.00%")
            self.assertEqual(sheet.freeze_panes, "A2")
            workbook.close()
            report.write_report(root, output)
            self.assertTrue(output.exists())

    def test_empty_redemption_export(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            export(root, "Redemption", "empty", [])
            data, _ = report.load_exports(root, "Redemption")
            self.assertTrue(data.empty)
            self.assertEqual(report.metrics(data)["Redeemed Units"], 0)
            export(root, "Accrual", "2024", [
                ["1", "Store A", "2024-12-01 12:00", "001", "Activate", "10.00"],
            ])
            report.write_report(root, root / "empty_redemption.xlsx")

    def test_online_origin_outside_year_and_missing_accrual_workbook(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            export(root, "Accrual", "2024", [
                ["eGift", "Online", "2024-12-01 12:00", "001", "Activate", "30.00"],
                ["1", "Store A", "2024-12-01 12:00", "002", "Activate", "10.00"],
            ])
            export(root, "Redemption", "all", [
                ["1", "Store A", "2025-01-01 12:00", "001", "Accrual / Redemption", "10.00"],
                ["1", "Store A", "2025-01-01 12:01", "001", "Reverse", "-2.00"],
                ["2", "Store B", "2026-01-01 12:00", "001", "Accrual / Redemption", "5.00"],
                ["2", "Store B", "2026-01-01 12:01", "001", "Reverse", "-1.00"],
                ["1", "Store A", "2026-01-01 12:00", "002", "Accrual / Redemption", "10.00"],
                ["2", "Store B", "2026-01-01 12:02", "003", "Accrual / Redemption", "7.00"],
                ["eGift", "Online", "2025-05-01 12:00", "001", "Campaign Expiration", "18.00"],
                ["1", "Store A", "2025-05-01 12:00", "002", "Campaign Expiration", "3.00"],
            ])
            output = root / "report.xlsx"
            report.write_report(root, output)
            workbook = load_workbook(output, data_only=True)

            def rows(name):
                values = list(workbook[name].values)
                return [dict(zip(values[0], row)) for row in values[1:]]

            total = next(row for row in rows("All Years") if row["Store Name"] == "Total")
            self.assertEqual(total["Redeemed Value"], 8)
            self.assertEqual(total["Unknown Accrual Date Units"], 3)
            self.assertEqual(total["Unknown Accrual Date Value"], 21)
            self.assertEqual(total["Expired Value"], 3)
            online = {row["Store Name"]: row for row in rows("eGift All Years")}
            self.assertEqual(online["Store A"]["Redeemed Value"], 8)
            self.assertEqual(online["Store B"]["Redeemed Value"], 4)
            self.assertEqual(online["Total"]["Redeemed Value"], 12)
            self.assertEqual(online["Total"]["Redeemed Units"], 1)
            self.assertNotIn("Online", online)
            exceptions = rows("Accrual Exceptions")
            outside = [r for r in exceptions if r["Accrual Status"] == "Outside allowed year"]
            self.assertTrue(outside)
            self.assertTrue(all(r["Known Accrual Year"] == "2024" for r in outside))
            self.assertTrue(all(r["Redemption Year"] == 2026 for r in outside))
            self.assertEqual(sum(r["Redeemed Value"] for r in outside if r["Store Name"] == "Total"), 14)
            self.assertTrue(any(r["Accrual Status"] == "No accrual history" for r in exceptions))
            workbook.close()

    def test_campaign_and_date_matching_prevent_false_eligibility(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            export(root, "Accrual", "all", [
                ["1", "Store A", "2024-12-01 12:00", "001", "Activate", "10.00"],
                ["1", "Store A", "2025-12-01 12:00", "002", "Activate", "10.00"],
            ])
            export(root, "Redemption", "all", [
                ["1", "Store A", "2024-12-02 12:00", "001", "Accrual / Redemption", "2.00"],
                ["1", "Store A", "2025-01-01 12:00", "002", "Accrual / Redemption", "2.00"],
            ])
            accrual, _ = report.load_exports(root, "Accrual")
            redemption, _ = report.load_exports(root, "Redemption")
            matched = report.match_redemptions(accrual, redemption)
            self.assertEqual(list(matched["Accrual Status"]), [
                "Outside allowed year", "Accrual after redemption",
            ])
            self.assertTrue(matched["Category"].eq("Unknown Accrual Date").all())
            redemption["Campaign"] = "Other Campaign"
            matched = report.match_redemptions(accrual, redemption)
            self.assertTrue(matched["Accrual Status"].eq("No accrual history").all())

    def test_invalid_amount_and_unknown_transaction_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = ["1", "Store A", "2025-01-01 12:00", "001", "Unexpected", "10.00"]
            export(root, "Redemption", "bad", [row])
            with self.assertRaisesRegex(ValueError, "Unknown"):
                report.load_exports(root, "Redemption")
            row[-1] = "invalid"
            export(root, "Redemption", "bad", [row])
            with self.assertRaisesRegex(ValueError, "Invalid amount"):
                report.load_exports(root, "Redemption")


if __name__ == "__main__":
    unittest.main()
