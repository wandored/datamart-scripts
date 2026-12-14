"""Budget validation and isolated PostgreSQL integration tests (no project credentials)."""

import importlib
from decimal import Decimal
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import pandas as pd
import psycopg2
from openpyxl import Workbook

from db_utils.dbconnect import DatabaseConnection

budget = importlib.import_module("src.budget-update")


def records():
    return pd.DataFrame([["Restaurant", "0010", "Sales - Food", 2026, 1, "1,200.50"]], columns=budget.COLUMNS, dtype=object)


class BudgetValidationTests(unittest.TestCase):
    def test_v2_connection_is_explicit_and_v1_uses_legacy_default(self):
        for target in ("v1", "v2"):
            with self.subTest(target=target), \
                    patch.object(budget, "consolidate", return_value=records()), \
                    patch("db_utils.v2_config.load_database_parameters", return_value={"database": "test_v2"}) as load, \
                    patch.object(budget, "DatabaseConnection") as connection, \
                    patch.object(budget, "import_records", return_value=dict(inserted=1, updated=0, unchanged=0, rejected=0)):
                self.assertEqual(budget.main(["--target", target, "--year", "2026"]), 0)
                connection.assert_called_once_with(connection_parameters={"database": "test_v2"} if target == "v2" else None)
                self.assertEqual(load.call_count, int(target == "v2"))

    def test_manual_runner_budget_opt_in(self):
        runner = importlib.import_module("src.run_v2_updates")
        with patch.object(runner.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as run:
            self.assertEqual(runner.main(["--budget-year", "2026", "--dry-run"]), 0)
        self.assertEqual(run.call_args_list[-3].args[0][1:],
                         ["-m", "src.budget-update", "--target", "v2", "--year", "2026", "--dry-run"])
        self.assertEqual(run.call_args_list[-2].args[0][1:],
                         ["-m", "src.refresh_reporting", "--dry-run"])
        self.assertEqual(run.call_args_list[-1].args[0][1:],
                         ["-m", "src.audit_recipes", "--dry-run"])

    def test_reject_invalid_records(self):
        for column, value in [
            ("name", ""), ("gl_number", None), ("gl_number", 10), ("account_name", " "),
            ("amount", ""), ("amount", "NaN"), ("amount", "inf"), ("amount", "oops"),
            ("amount", "1,2"), ("period", 0), ("period", 14), ("period", "1.5"),
            ("year", "2026.0"), ("year", 2025),
        ]:
            with self.subTest(column=column, value=value):
                frame = records()
                frame.at[0, column] = value
                with self.assertRaises(budget.ValidationError) as error:
                    budget.validate_records(frame, 2026)
                self.assertEqual(error.exception.rejected, 1)

    def test_decimal_identifiers_and_duplicates(self):
        frame = budget.validate_records(records(), 2026)
        self.assertEqual(frame.iloc[0].gl_number, "0010")
        self.assertEqual(frame.iloc[0].amount, Decimal("1200.50"))
        self.assertEqual(budget.amount_value("(1,234.56)"), Decimal("-1234.56"))
        with self.assertRaises(budget.ValidationError) as error:
            budget.validate_records(pd.concat([frame, frame], ignore_index=True), 2026)
        self.assertEqual(error.exception.rejected, 2)

    def test_exports_and_offline_dry_run(self):
        for file_format in ("csv", "xlsx"):
            with self.subTest(file_format=file_format), tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                row = {"Account": "0010 - Sales - Food", **{period: "0" for period in budget.PERIODS}}
                if file_format == "csv":
                    row.update(Location="Restaurant", glaccountnumber="0010", Account="Sales - Food", Year="2025", Extra="ignored")
                    pd.DataFrame([row]).to_csv(path / "budget.csv", index=False)
                else:
                    workbook = Workbook()
                    sheet = workbook.active
                    sheet["B2"] = "Restaurant"
                    sheet.append(list(row))
                    sheet.append(list(row.values()))
                    workbook.save(path / "budget.xlsx")
                frame = budget.consolidate(path, path / "output", 2026, file_format)
                self.assertEqual(len(frame), 13)
                self.assertEqual(set(frame.period), set(range(1, 14)))
                self.assertEqual(set(frame.year), {2026})
                self.assertEqual(set(frame.gl_number), {"0010"})
                self.assertEqual(set(frame.account_name), {"Sales - Food"})
                with patch.object(budget, "DatabaseConnection", side_effect=AssertionError("Dry run connected")):
                    self.assertEqual(budget.main(["--target", "v2", "--year", "2026", "--dry-run", "--consolidated-csv", str(path / "output/2026budgets.csv")]), 0)

    def test_invalid_export_remains_available_for_review(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            row = {"Location": "Restaurant", "glaccountnumber": "0010", "Account": "Sales", **{p: "" for p in budget.PERIODS}}
            pd.DataFrame([row]).to_csv(path / "budget.csv", index=False)
            with self.assertRaises(budget.ValidationError) as error:
                budget.consolidate(path, path / "out", 2026, "csv")
            self.assertEqual(error.exception.rejected, 13)
            self.assertTrue((path / "out/2026budgets.csv").exists())

    def test_excel_reads_location_and_budgets_from_same_active_sheet(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            workbook = Workbook()
            first = workbook.active
            first["B2"] = "Other Restaurant"
            first.append(["Account", *budget.PERIODS])
            first.append(["0099 - Other Sales", *(["99"] * 13)])
            selected = workbook.create_sheet("Selected Budget")
            selected["B2"] = "Restaurant"
            selected.append(["Account", *budget.PERIODS])
            selected.append(["0010 - Sales", *(["12.50"] * 13)])
            workbook.active = 1
            workbook.save(path / "budget.xlsx")
            frame = budget.consolidate(path, path / "out", 2026, "xlsx")
            self.assertEqual(set(frame.name), {"Restaurant"})
            self.assertEqual(set(frame.gl_number), {"0010"})
            self.assertEqual(set(frame.amount), {Decimal("12.50")})


@unittest.skipUnless(os.environ.get("BUDGET_TEST_DSN"), "Set BUDGET_TEST_DSN to an empty disposable PostgreSQL database")
class BudgetPostgresTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.parameters = psycopg2.extensions.parse_dsn(os.environ["BUDGET_TEST_DSN"])
        with DatabaseConnection(connection_parameters=cls.parameters) as db:
            db.execute("CREATE SCHEMA core")
            db.execute("CREATE TABLE core.restaurants (id integer PRIMARY KEY, name text)")
            db.execute("CREATE TABLE core.gl_accounts (gl_number text PRIMARY KEY)")
            db.execute("""CREATE TABLE core.budgets (
                restaurant_id integer REFERENCES core.restaurants, gl_number text REFERENCES core.gl_accounts,
                account_name text, year integer, period integer CHECK (period BETWEEN 1 AND 13), amount numeric,
                PRIMARY KEY (restaurant_id, gl_number, account_name, year, period))""")
            db.execute("CREATE TABLE public.restaurants (locationid integer, name text, email text)")
            db.execute("CREATE TABLE public.glaccount (glaccountnumber text)")
            db.execute("CREATE TABLE public.budgets (LIKE core.budgets INCLUDING ALL)")
            db.execute("ALTER TABLE public.budgets RENAME COLUMN restaurant_id TO location")
            db.execute("INSERT INTO core.restaurants VALUES (1, 'Restaurant')")
            db.execute("INSERT INTO core.gl_accounts VALUES ('0010')")
            db.execute("INSERT INTO public.restaurants VALUES (1, 'Restaurant', 'test@example.invalid')")
            db.execute("INSERT INTO public.glaccount VALUES ('0010')")

    def test_transactional_upserts_and_rollback(self):
        for target, schema in [("v1", "public"), ("v2", "core")]:
            with self.subTest(target=target):
                frame = budget.validate_records(records(), 2026)
                def run(source):
                    with DatabaseConnection(connection_parameters=self.parameters) as db:
                        return budget.import_records(db, source, target)
                self.assertEqual(run(frame), dict(inserted=1, updated=0, unchanged=0, rejected=0))
                self.assertEqual(run(frame), dict(inserted=0, updated=0, unchanged=1, rejected=0))
                frame.at[0, "amount"] = Decimal("2.25")
                self.assertEqual(run(frame), dict(inserted=0, updated=1, unchanged=0, rejected=0))
                self.assertEqual(run(frame.assign(period=2))["inserted"], 1)
                self.assertEqual(run(frame)["unchanged"], 1)
                with self.assertRaises(budget.ValidationError):
                    run(frame.assign(gl_number="unknown"))
                with self.assertRaises(psycopg2.Error):
                    with DatabaseConnection(connection_parameters=self.parameters) as db:
                        budget.import_records(db, frame.assign(amount=Decimal("9")), target)
                        db.execute("SELECT 1 / 0")
                with DatabaseConnection(connection_parameters=self.parameters) as db:
                    db.execute(f"SELECT amount FROM {schema}.budgets")
                    self.assertEqual(db.fetchone()["amount"], Decimal("2.25"))
                    db.execute(f"SELECT count(*) AS total FROM {schema}.budgets")
                    self.assertEqual(db.fetchone()["total"], 2)
                with self.assertRaises(budget.ValidationError):
                    run(frame.assign(name="Missing"))
                with DatabaseConnection(connection_parameters=self.parameters) as db:
                    if target == "v2":
                        db.execute("INSERT INTO core.restaurants VALUES (2, 'Restaurant')")
                    else:
                        db.execute("INSERT INTO public.restaurants VALUES (2, 'Restaurant', 'test@example.invalid')")
                with self.assertRaises(budget.ValidationError):
                    run(frame)


if __name__ == "__main__":
    unittest.main()
