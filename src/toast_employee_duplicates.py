"""Export Toast employees and duplicate-email records for manual R365 review."""

import argparse
from collections import defaultdict
import csv
import logging
from pathlib import Path
from uuid import UUID

import requests

from db_utils.toast_utils import ToastClient
from src.toast_sync.labor import fetch_employees
from src.toast_sync.locations import get_configured_restaurants


EMPLOYEE_COLUMNS = (
    "restaurant_guid", "restaurant_name", "guid", "v2EmployeeGuid",
    "externalEmployeeId", "firstName", "chosenName", "lastName", "email",
    "normalized_email", "status", "deleted", "deletedDate", "modifiedDate",
)
DUPLICATE_COLUMNS = (*EMPLOYEE_COLUMNS, "group_scope", "group_size",
                     "active_count", "archived_count", "unknown_count",
                     "review_reason", "primary_candidate_guid",
                     "primary_candidate_externalEmployeeId", "is_primary_candidate")


def employee_rows(employees, location):
    """Allowlist review fields; never export passcodes or full API payloads."""
    rows = []
    seen = {}
    for employee in employees:
        if not isinstance(employee, dict) or not employee.get("guid"):
            raise ValueError("Employee record is missing a GUID")
        row = {key: employee.get(key) for key in EMPLOYEE_COLUMNS}
        email = employee.get("email")
        if email is not None and not isinstance(email, str):
            raise ValueError("Employee email must be a string or null")
        external_id = employee.get("externalEmployeeId")
        if external_id is not None and not isinstance(external_id, str):
            raise ValueError("Employee externalEmployeeId must be a string or null")
        deleted = employee.get("deleted")
        status = "Archived" if deleted is True else "Active" if deleted is False else "Unknown"
        # Toast uses a 1970 deletedDate placeholder on active records. The
        # boolean archive flag, rather than presence of a date, defines status.
        row.update(restaurant_guid=str(location["toast_guid"]),
                   restaurant_name=location.get("name", ""),
                   normalized_email=(email or "").strip().casefold(), status=status)
        if row["guid"] in seen:
            if seen[row["guid"]] != row:
                raise ValueError("Conflicting employee records for the same GUID")
            continue
        seen[row["guid"]] = row
        rows.append(row)
    return rows


def find_duplicates(rows, scope="restaurant"):
    """Match nonblank normalized emails with at least two distinct known IDs."""
    if scope not in ("restaurant", "company"):
        raise ValueError("scope must be restaurant or company")
    groups = defaultdict(list)
    for row in rows:
        if row["normalized_email"]:
            key = (row["restaurant_guid"] if scope == "restaurant" else "company",
                   row["normalized_email"])
            groups[key].append(row)
    duplicates = []
    for key, group in sorted(groups.items()):
        ids = {row["externalEmployeeId"] for row in group
               if row["externalEmployeeId"] and row["externalEmployeeId"].strip()}
        if len(ids) < 2:
            continue
        active = [row for row in group if row["status"] == "Active"]
        archived = [row for row in group if row["status"] == "Archived"]
        unknown = [row for row in group if row["status"] == "Unknown"]
        missing_id = any(not row["externalEmployeeId"] or not row["externalEmployeeId"].strip()
                         for row in group)
        if unknown:
            reason = "unknown_or_inconsistent_status"
        elif missing_id:
            reason = "missing_external_employee_id"
        elif not active:
            reason = "no_active_record"
        elif len(active) > 1:
            reason = "multiple_active_records"
        elif not archived:
            reason = "no_archived_record"
        elif any(row["externalEmployeeId"] == active[0]["externalEmployeeId"] for row in archived):
            reason = "active_id_also_archived"
        else:
            reason = "active_with_archived_duplicates"
        primary = active[0] if reason == "active_with_archived_duplicates" else None
        for row in sorted(group, key=lambda row: (row["restaurant_guid"], row["guid"])):
            duplicates.append({
                **row, "group_scope": key[0], "group_size": len(group),
                "active_count": len(active), "archived_count": len(archived),
                "unknown_count": len(unknown), "review_reason": reason,
                "primary_candidate_guid": primary["guid"] if primary else "",
                "primary_candidate_externalEmployeeId": primary["externalEmployeeId"] if primary else "",
                "is_primary_candidate": row is primary,
            })
    return duplicates


def write_csv(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restaurant-guid", action="append", type=UUID,
                        help="Limit to a restaurant GUID; repeat for multiple. Bypasses database lookup.")
    parser.add_argument("--scope", choices=("restaurant", "company"), default="restaurant",
                        help="Compare within restaurants (default), or across all selected locations.")
    parser.add_argument("--email", help="Only export records matching this email (case insensitive).")
    parser.add_argument("--output-dir", type=Path, default=Path("output/toast_employee_duplicates"))
    args = parser.parse_args(argv)
    if args.email is not None and not args.email.strip():
        parser.error("--email must not be blank")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        locations = ([{"toast_guid": str(guid), "name": ""} for guid in args.restaurant_guid]
                     if args.restaurant_guid else get_configured_restaurants())
        locations = list({str(loc["toast_guid"]): loc for loc in locations}.values())
        rows = []
        if locations:
            client = ToastClient(load_locations=False, credential_profile="labor")
            for location in locations:
                try:
                    employees = fetch_employees(client, str(location["toast_guid"]))
                except requests.HTTPError as exc:
                    status = exc.response.status_code if exc.response is not None else "unknown"
                    logging.error("Toast employee GET rejected for restaurant %s: HTTP %s",
                                  location["toast_guid"], status)
                    raise
                rows.extend(employee_rows(employees, location))
                logging.info("Restaurant %s: fetched %d employee records", location["toast_guid"], len(employees))
        fetched_count = len(rows)
        if args.email:
            rows = [row for row in rows if row["normalized_email"] == args.email.strip().casefold()]
        duplicates = find_duplicates(rows, args.scope)
        # Complete every GET before writing reports, so a failed location cannot
        # produce a partial report that looks like a successful company scan.
        args.output_dir.mkdir(parents=True, exist_ok=True)
        write_csv(args.output_dir / "employees.csv", EMPLOYEE_COLUMNS, rows)
        write_csv(args.output_dir / "duplicate_emails.csv", DUPLICATE_COLUMNS, duplicates)
        groups = {(row["group_scope"], row["normalized_email"]) for row in duplicates}
        candidates = sum(row["is_primary_candidate"] for row in duplicates)
        logging.info("Fetched %d employees; %d selected; %d missing email; %d missing externalEmployeeId; %d unknown status",
                     fetched_count, len(rows), sum(not row["normalized_email"] for row in rows),
                     sum(not row["externalEmployeeId"] or not row["externalEmployeeId"].strip() for row in rows),
                     sum(row["status"] == "Unknown" for row in rows))
        logging.info("%d duplicate-email groups (%d records); %d primary candidates; reports: %s",
                     len(groups), len(duplicates), candidates, args.output_dir)
        return 0
    except Exception as exc:
        # Exception messages and API bodies may contain employee data or secrets.
        logging.error("Employee report failed (%s); reports were not completed", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
