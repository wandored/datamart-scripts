"""Validate R365 budget exports and transactionally upsert V1 or V2 budgets."""

import argparse
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re

import pandas as pd
import psycopg2
from psycopg2 import sql
from openpyxl import load_workbook

from db_utils.dbconnect import DatabaseConnection


PERIODS = [f"Period {period:02}" for period in range(1, 14)]
COLUMNS = ["name", "gl_number", "account_name", "year", "period", "amount"]
KEYS = COLUMNS[:-1]
DECIMAL_TEXT = r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?"


class ValidationError(ValueError):
    """An import must be rejected in full; no records may be committed."""

    def __init__(self, message, rejected=0):
        super().__init__(message)
        self.rejected = rejected


def fiscal_year(value):
    value = str(value).strip()
    if not re.fullmatch(r"[0-9]{4}", value) or not 1000 <= int(value) <= 9999:
        raise ValidationError("Fiscal year must be a four-digit integer.")
    return int(value)


def amount_value(value):
    # Blank cells are invalid, rather than implicitly zero budgets.
    value = str(value).strip()
    if not re.fullmatch(rf"[+-]?{DECIMAL_TEXT}|\({DECIMAL_TEXT}\)", value):
        raise ValueError("Invalid amount")
    try:
        result = Decimal(value.replace(",", "").replace("(", "-").replace(")", ""))
    except InvalidOperation:
        raise ValueError("Invalid amount") from None
    if not result.is_finite():
        raise ValueError("Invalid amount")
    return result


def validate_records(frame, year):
    """Validate long records without coercing identifiers through numeric types."""
    year = fiscal_year(year)
    missing = set(COLUMNS) - set(frame.columns)
    if missing:
        raise ValidationError("Missing consolidated columns: " + ", ".join(sorted(missing)), len(frame))
    frame = frame[COLUMNS].copy()
    invalid = pd.Series(False, index=frame.index)
    for column in ("name", "gl_number", "account_name"):
        # Strings such as NA remain strings. Actual nulls/blank identifiers fail.
        invalid |= frame[column].isna() | frame[column].map(lambda v: not isinstance(v, str) or not v.strip())
        frame[column] = frame[column].map(lambda v: v.strip() if isinstance(v, str) else v)
    for index, row in frame.iterrows():
        try:
            if fiscal_year(row["year"]) != year:
                raise ValueError("Year mismatch")
            period = str(row["period"]).strip()
            if not re.fullmatch(r"[0-9]{1,2}", period) or not 1 <= int(period) <= 13:
                raise ValueError("Invalid period")
            frame.at[index, "year"] = year
            frame.at[index, "period"] = int(period)
            frame.at[index, "amount"] = amount_value(row["amount"])
        except ValueError:
            invalid.at[index] = True
    invalid |= frame.duplicated(KEYS, keep=False)
    if invalid.any():
        raise ValidationError("Invalid identifiers, fiscal values, amounts or duplicate budget keys; review consolidated CSV.", int(invalid.sum()))
    if frame.empty:
        raise ValidationError("No budget records found.")
    return frame


def consolidate(folder_path, output_path, year, file_format):
    year = fiscal_year(year)
    paths = sorted(Path(folder_path).glob(f"*.{file_format}"))
    if not paths:
        raise ValidationError(f"No {file_format} budget exports found.")
    frames = []
    for path in paths:
        if file_format == "csv":
            frame = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
            frame = frame.rename(columns={"Location": "name", "glaccountnumber": "gl_number", "Account": "account_name"})
        else:
            workbook = load_workbook(path, data_only=True, read_only=True)
            try:
                sheet_name = workbook.active.title
                location = workbook[sheet_name]["B2"].value
            finally:
                workbook.close()
            frame = pd.read_excel(path, sheet_name=sheet_name, engine="openpyxl",
                                  skiprows=2, dtype=str, keep_default_na=False)
            frame["name"] = location
            if "Account" not in frame:
                raise ValidationError(f"{path.name}: missing Account column.")
            accounts = frame["Account"].str.partition(" - ")
            frame["gl_number"] = accounts[0]
            frame["account_name"] = accounts[2]
        missing = set(["name", "gl_number", "account_name", *PERIODS]) - set(frame.columns)
        if missing:
            raise ValidationError(f"{path.name}: missing export columns: {', '.join(sorted(missing))}")
        # The selected fiscal year labels this export, as in the original importer.
        frame["year"] = year
        long = frame.melt(id_vars=KEYS[:-1], value_vars=PERIODS, var_name="period", value_name="amount")
        long["period"] = long["period"].str[-2:].map(int)
        frames.append(long[COLUMNS])
    combined = pd.concat(frames, ignore_index=True).astype(object)
    output = Path(output_path) / f"{year}budgets.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    # Preserve even invalid source values for review before validation fails.
    combined.to_csv(output, index=False)
    return validate_records(combined, year)


def read_budget_files():
    return consolidate("./downloads/budgets", "./output", input("Enter the year you want to update: "), "csv")


def process_budgets_xlsx(folder_path, output_path, year):
    return consolidate(folder_path, output_path, year, "xlsx")


def import_records(db, frame, target):
    """Stage, validate references and upsert inside the caller's transaction."""
    schema, restaurant_key = ("core", "restaurant_id") if target == "v2" else ("public", "location")
    table = sql.Identifier(schema, "budgets")
    key = sql.Identifier(restaurant_key)
    db.execute(sql.SQL("CREATE TEMP TABLE budget_stage ON COMMIT DROP AS SELECT {key}, gl_number, account_name, year, period, amount FROM {table} WITH NO DATA").format(key=key, table=table))
    if target == "v2":
        db.execute("SELECT id AS restaurant_id, name FROM core.restaurants")
    else:
        db.execute("SELECT locationid AS restaurant_id, name FROM public.restaurants WHERE email IS NOT NULL")
    restaurants = {}
    for row in db.fetchall():
        restaurants.setdefault(row["name"], []).append(row["restaurant_id"])
    if target == "v2":
        db.execute("SELECT gl_number FROM core.gl_accounts")
    else:
        db.execute("SELECT glaccountnumber::text AS gl_number FROM public.glaccount")
    accounts = {row["gl_number"] for row in db.fetchall()}
    records, invalid = [], 0
    for row in frame.itertuples(index=False):
        ids = restaurants.get(row.name, [])
        if len(ids) != 1 or ids[0] is None or row.gl_number not in accounts:
            invalid += 1
        else:
            records.append((ids[0], row.gl_number, row.account_name, row.year, row.period, row.amount))
    if invalid:
        raise ValidationError("Unmapped/ambiguous restaurants or unknown GL account references.", invalid)
    # Check again after name resolution: two names could resolve to one ID.
    keys = [row[:-1] for row in records]
    duplicates = pd.Series(keys, dtype=object).duplicated(keep=False)
    if duplicates.any():
        raise ValidationError("Duplicate resolved budget keys.", int(duplicates.sum()))
    db.executemany(sql.SQL("INSERT INTO pg_temp.budget_stage ({key}, gl_number, account_name, year, period, amount) VALUES %s").format(key=key), records)
    # Serialize budget writers so comparison counts describe the committed upsert.
    db.execute(sql.SQL("LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE").format(table=table))
    match = sql.SQL("b.{key} = s.{key} AND b.gl_number = s.gl_number AND b.account_name = s.account_name AND b.year = s.year AND b.period = s.period").format(key=key)
    db.execute(sql.SQL("""SELECT count(*) FILTER (WHERE b.{key} IS NULL) AS inserted,
        count(*) FILTER (WHERE b.{key} IS NOT NULL AND b.amount IS DISTINCT FROM s.amount) AS updated,
        count(*) FILTER (WHERE b.{key} IS NOT NULL AND b.amount IS NOT DISTINCT FROM s.amount) AS unchanged
        FROM pg_temp.budget_stage s LEFT JOIN {table} b ON {match}""").format(key=key, table=table, match=match))
    summary = dict(db.fetchone())
    db.execute(sql.SQL("""INSERT INTO {table} AS b ({key}, gl_number, account_name, year, period, amount)
        SELECT {key}, gl_number, account_name, year, period, amount FROM pg_temp.budget_stage
        ON CONFLICT ({key}, gl_number, account_name, year, period)
        DO UPDATE SET amount = EXCLUDED.amount WHERE b.amount IS DISTINCT FROM EXCLUDED.amount""").format(table=table, key=key))
    return {**summary, "rejected": 0}


def print_summary(summary):
    print("Budget records: " + "; ".join(f"{key}={value:,}" for key, value in summary.items()))


def run_module(options):
    from src.maintenance_results import ModuleResult
    code = main(['--target', 'v2', '--year', options.budget_year] +
                (['--dry-run'] if options.dry_run else []))
    return ModuleResult('budget-update', 'FAILED' if code else 'SUCCESS',
                        errors=['Budget update failed; inspect the budget input and validation diagnostics.'] if code else [])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=("v1", "v2"), default="v1", help="Default v1 preserves the legacy connection")
    parser.add_argument("--format", choices=("csv", "xlsx"), default="xlsx")
    parser.add_argument("--year", help="Fiscal year; prompts when omitted")
    parser.add_argument("--folder", default="./downloads/budgets")
    parser.add_argument("--output", default="./output")
    parser.add_argument("--consolidated-csv", help="Import a previously reviewed long-format CSV instead of exports")
    parser.add_argument("--dry-run", action="store_true", help="Validate local files without database access")
    args = parser.parse_args(argv)
    try:
        year = fiscal_year(args.year if args.year is not None else input("Enter the year you want to update: "))
        if args.consolidated_csv:
            frame = validate_records(pd.read_csv(args.consolidated_csv, dtype=str, keep_default_na=False), year)
        else:
            frame = consolidate(args.folder, args.output, year, args.format)
        if args.dry_run:
            print(f"Validated {len(frame):,} records. Dry run: no database connection opened; references and change counts require an import.")
            return 0
        parameters = None
        if args.target == "v2":
            from db_utils.v2_config import load_database_parameters
            parameters = load_database_parameters()
        with DatabaseConnection(connection_parameters=parameters) as db:
            summary = import_records(db, frame, args.target)
        print_summary(summary)
        print(f"{args.target.upper()} budget import committed.")
    except ValidationError as error:
        print_summary(dict(inserted=0, updated=0, unchanged=0, rejected=error.rejected))
        parser.exit(1, f"Budget validation failed: {error} No records committed.\n")
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        # Do not expose driver/configuration exceptions containing credentials.
        parser.exit(1, "Budget import failed; verify files, configuration, references and table definitions. No records committed.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
