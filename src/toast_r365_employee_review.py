"""Read Toast and R365 employees and report archived POS IDs for manual correction."""

import argparse
from collections import defaultdict
import csv
from datetime import date
import logging
from pathlib import Path
import sys
from uuid import UUID

import requests

from db_utils.r365_importers import get_employees, get_locations
from db_utils.r365_utils import R365Client, R365ODataClient
from db_utils.toast_utils import ToastClient, ToastLaborConfigurationError, fetch_employees
from src.toast_employee_duplicates import EMPLOYEE_COLUMNS, employee_rows, write_csv
from src.toast_sync.locations import get_configured_restaurants


REVIEW_COLUMNS = (
    "r365_employee_id", "r365_first_name", "r365_last_name", "r365_inactive",
    "r365_primary_location", "toast_restaurant", "toast_restaurant_guid",
    "current_pos_employee_id", "archived_toast_guid", "archived_external_employee_id",
    "archived_first_name", "archived_last_name", "archived_email", "archived_date",
    "match_basis", "active_candidate_count", "active_candidate_guids",
    "proposed_active_toast_guid", "active_external_employee_id", "active_email",
    "active_first_name", "active_last_name", "active_guid_r365_employee_ids", "review_status",
)
ACTIVE_STATUS_COLUMNS = (
    "toast_restaurant", "toast_restaurant_guid", "active_toast_guid",
    "external_employee_id", "first_name", "last_name", "email",
    "r365_employee_ids", "r365_employee_names", "active_r365_employee_ids",
    "inactive_r365_employee_ids", "unknown_status_r365_employee_ids",
    "has_active_r365_match", "mapping_status", "additional_locations", "toast_email",
)
ACTIVE_EMPLOYEE_COLUMNS = (
    "toast_restaurant", "active_toast_guid", "first_name", "last_name", "email", "active_state_in_r365",
    "additional_locations",
)
EXCLUDED_EMAIL_DOMAINS = {"centraarchy.com", "example.com"}
EXCEPTION_COLUMNS = (
    *ACTIVE_STATUS_COLUMNS, "candidate_r365_employee_id", "candidate_r365_first_name",
    "candidate_r365_last_name", "candidate_r365_inactive", "candidate_current_pos_id",
    "candidate_r365_primary_location", "candidate_match_basis", "identity_corroborated",
    "other_active_toast_guids", "review_action",
)


def uuid_key(value):
    try:
        return str(UUID(str(value).strip()))
    except (ValueError, TypeError, AttributeError):
        return None


def normalized(value):
    return (value or "").strip().casefold()


def same_name(left, right):
    return all(normalized(left.get(key)) and normalized(left.get(key)) == normalized(right.get(key))
               for key in ("firstName", "lastName"))


def r365_name_matches(toast, r365):
    name = dict(r365)
    last_name = normalized(name.get("lastName"))
    if r365.get("inactive") is True and last_name.endswith(" - inactive"):
        name["lastName"] = last_name.removesuffix(" - inactive").strip()
    return same_name(toast, name)


def match_basis(archived, other):
    """Names are fallback evidence only; never recommend a change on name alone."""
    if (archived["externalEmployeeId"] and archived["externalEmployeeId"].strip()
            and archived["externalEmployeeId"] == other["externalEmployeeId"]):
        return "externalEmployeeId"
    if archived["normalized_email"] and archived["normalized_email"] == other["normalized_email"]:
        return "email"
    if same_name(archived, other):
        return "name_only"
    return None


def index_r365_by_pos(r365_rows):
    by_pos = defaultdict(dict)
    for row in r365_rows:
        key = uuid_key(row.get("posEmployeeId"))
        if not key:
            continue
        employee_id = uuid_key(row.get("employeeId"))
        if not employee_id:
            raise ValueError("R365 employee with a GUID POS ID is missing a valid employeeId")
        prior = by_pos[key].get(employee_id)
        if prior is not None and prior != row:
            raise ValueError("Conflicting R365 employee/POS records")
        by_pos[key][employee_id] = row
    return by_pos


def fetch_pos_employee_links():
    """Read actual location-specific integration IDs, including merged records."""
    return list(R365ODataClient().get_all("POSEmployee", params={
        "$select": "posid,location_id,employee_id",
    }))


def fetch_employee_emails():
    """The REST labor employee response has no email; join OData by employee ID."""
    emails = {}
    for row in R365ODataClient().get_all("Employee", params={"$select": "employeeId,email"}):
        employee_id = uuid_key(row.get("employeeId"))
        email = row.get("email")
        if not employee_id or (email is not None and not isinstance(email, str)):
            raise ValueError("Invalid R365 employee email record")
        email = (email or "").strip()
        if employee_id in emails and emails[employee_id] != email:
            raise ValueError("Conflicting R365 employee emails")
        emails[employee_id] = email
    return emails


def build_active_status_review(toast_rows, r365_rows, pos_links=(), location_names=None,
                               employee_emails=None):
    """Match exact primary or linked POS GUIDs to the R365 employee's status."""
    by_pos = index_r365_by_pos(r365_rows)
    employees = {}
    employee_locations = defaultdict(set)
    linked_locations = defaultdict(set)
    names = {uuid_key(key): value for key, value in (location_names or {}).items()}
    emails = {uuid_key(key): value for key, value in (employee_emails or {}).items()}
    for row in r365_rows:
        employee_id = uuid_key(row.get("employeeId"))
        if not employee_id:
            raise ValueError("R365 employee is missing a valid employeeId")
        if employee_id in employees and employees[employee_id].get("inactive") != row.get("inactive"):
            raise ValueError("Conflicting R365 employee status")
        employees[employee_id] = row
        for location in [row.get("primaryLocation"), *(row.get("otherLocations") or [])]:
            if location and uuid_key(location.get("id")):
                location_id = uuid_key(location["id"])
                employee_locations[employee_id].add(location_id)
                if location.get("name"):
                    names[location_id] = location["name"]
    for link in pos_links:
        employee_id = uuid_key(link.get("employee_id"))
        pos_id = uuid_key(link.get("posid"))
        location_id = uuid_key(link.get("location_id"))
        if not employee_id or not pos_id:
            continue
        # Never infer active status when a link's employee isn't in REST scope.
        employee = employees.get(employee_id, {"employeeId": employee_id})
        by_pos[pos_id][employee_id] = employee
        if location_id:
            employee_locations[employee_id].add(location_id)
            linked_locations[pos_id].add(location_id)
    review = []
    for toast in toast_rows:
        if toast["status"] != "Active":
            continue
        matches = by_pos.get(uuid_key(toast["guid"]), {})
        active = sorted(key for key, row in matches.items() if row.get("inactive") is False)
        inactive = sorted(key for key, row in matches.items() if row.get("inactive") is True)
        unknown = sorted(key for key, row in matches.items() if type(row.get("inactive")) is not bool)
        if not matches:
            status = "no_r365_pos_match"
        elif unknown:
            status = "unknown_r365_status"
        elif active and inactive:
            status = "mixed_active_and_inactive_r365_mappings"
        elif active:
            status = "active_in_r365"
        else:
            status = "inactive_in_r365"
        other_locations = set()
        for employee_id in matches:
            for location_id in employee_locations[employee_id]:
                location_name = names.get(location_id, location_id)
                if (location_id not in linked_locations[uuid_key(toast["guid"])]
                        and normalized(location_name) != normalized(toast["restaurant_name"])):
                    other_locations.add(location_name)
        review.append({
            "toast_restaurant": toast["restaurant_name"],
            "toast_restaurant_guid": toast["restaurant_guid"], "active_toast_guid": toast["guid"],
            "external_employee_id": toast["externalEmployeeId"], "first_name": toast["firstName"],
            "last_name": toast["lastName"],
            "email": "; ".join(sorted({emails[key] for key in matches if emails.get(key)}, key=str.casefold)),
            "toast_email": toast["email"],
            "r365_employee_ids": ";".join(sorted(matches)),
            "r365_employee_names": ";".join(
                " ".join(filter(None, (matches[key].get("firstName"), matches[key].get("lastName"))))
                for key in sorted(matches)),
            "active_r365_employee_ids": ";".join(active),
            "inactive_r365_employee_ids": ";".join(inactive),
            "unknown_status_r365_employee_ids": ";".join(unknown),
            "has_active_r365_match": bool(active), "mapping_status": status,
            "additional_locations": "; ".join(sorted(other_locations, key=str.casefold)),
        })
    return review


def build_review(toast_rows, r365_rows):
    by_restaurant = defaultdict(list)
    for row in toast_rows:
        by_restaurant[row["restaurant_guid"]].append(row)
    by_pos = index_r365_by_pos(r365_rows)
    review = []
    for archived in toast_rows:
        if archived["status"] != "Archived":
            continue
        archived_key = uuid_key(archived["guid"])
        r365_matches = by_pos.get(archived_key, {})
        if not r365_matches:
            continue
        candidates = [row for row in by_restaurant[archived["restaurant_guid"]]
                      if row["status"] != "Archived" and row["guid"] != archived["guid"]
                      and match_basis(archived, row)]
        active = [row for row in candidates if row["status"] == "Active"]
        primary = active[0] if len(active) == 1 else None
        active_owners = by_pos.get(uuid_key(primary["guid"]), {}) if primary else {}
        for employee_id, r365 in sorted(r365_matches.items()):
            basis = match_basis(archived, primary) if primary else ""
            if any(row["status"] == "Unknown" for row in candidates):
                status = "manual_review_unknown_toast_status"
            elif not active:
                status = "manual_review_no_active_match"
            elif len(active) > 1:
                status = "manual_review_multiple_active_matches"
            elif basis == "name_only":
                status = "manual_review_name_only"
            elif not same_name(archived, primary):
                status = "manual_review_toast_name_mismatch"
            elif not r365_name_matches(primary, r365):
                status = "manual_review_r365_name_mismatch"
            elif len(r365_matches) > 1:
                status = "manual_review_archived_guid_on_multiple_r365_employees"
            elif set(active_owners) - {employee_id}:
                status = "manual_review_active_guid_on_other_r365_employee"
            elif employee_id in active_owners:
                status = "already_linked_to_active_guid"
            else:
                status = "correction_candidate"
            # Only unambiguous, corroborated candidates receive a proposed ID.
            proposed = primary if status == "correction_candidate" else None
            review.append({
                "r365_employee_id": employee_id, "r365_first_name": r365.get("firstName"),
                "r365_last_name": r365.get("lastName"), "r365_inactive": r365.get("inactive"),
                "r365_primary_location": (r365.get("primaryLocation") or {}).get("name"),
                "toast_restaurant": archived["restaurant_name"],
                "toast_restaurant_guid": archived["restaurant_guid"],
                "current_pos_employee_id": r365["posEmployeeId"],
                "archived_toast_guid": archived["guid"],
                "archived_external_employee_id": archived["externalEmployeeId"],
                "archived_first_name": archived["firstName"], "archived_last_name": archived["lastName"],
                "archived_email": archived["email"], "archived_date": archived["deletedDate"],
                "match_basis": basis, "active_candidate_count": len(active),
                "active_candidate_guids": ";".join(sorted(row["guid"] for row in active)),
                "proposed_active_toast_guid": proposed["guid"] if proposed else "",
                "active_external_employee_id": primary["externalEmployeeId"] if primary else "",
                "active_email": primary["email"] if primary else "",
                "active_first_name": primary["firstName"] if primary else "",
                "active_last_name": primary["lastName"] if primary else "",
                "active_guid_r365_employee_ids": ";".join(sorted(active_owners)),
                "review_status": status,
            })
    proposed_owners = defaultdict(set)
    for row in review:
        if row["proposed_active_toast_guid"]:
            proposed_owners[row["proposed_active_toast_guid"]].add(row["r365_employee_id"])
    for row in review:
        if len(proposed_owners[row["proposed_active_toast_guid"]]) > 1:
            row["review_status"] = "manual_review_multiple_r365_employees_for_active_guid"
            row["proposed_active_toast_guid"] = ""
    return review


def active_employee_report(active_status):
    states = {
        "active_in_r365": "Active",
        "inactive_in_r365": "Inactive",
        "no_r365_pos_match": "No matching GUID",
        "unknown_r365_status": "Unknown",
        "mixed_active_and_inactive_r365_mappings": "Mixed active/inactive",
    }
    return [{key: states[row["mapping_status"]] if key == "active_state_in_r365" else row[key]
             for key in ACTIVE_EMPLOYEE_COLUMNS}
            for row in active_status
            if normalized(row["toast_email"]).rpartition("@")[2] not in EXCLUDED_EMAIL_DOMAINS]


def print_non_active_employees(report):
    """Print CSV rows needing review; the full report remains on disk."""
    writer = csv.DictWriter(sys.stdout, fieldnames=ACTIVE_EMPLOYEE_COLUMNS)
    writer.writeheader()
    writer.writerows(row for row in report if row["active_state_in_r365"] != "Active")


def build_active_exceptions(toast_rows, r365_rows, active_status):
    """Start with active Toast employees; historical links alone aren't failures.

    Candidate R365 records locate an employee whose primary POS ID may be wrong.
    They do not establish that a merge or status update is appropriate.
    """
    by_pos = index_r365_by_pos(r365_rows)
    by_restaurant = defaultdict(list)
    for row in toast_rows:
        by_restaurant[row["restaurant_guid"]].append(row)
    toast_index = {(row["restaurant_guid"], row["guid"]): row for row in toast_rows}
    exceptions = []
    for audit in active_status:
        if audit["has_active_r365_match"]:
            continue
        toast = toast_index[(audit["toast_restaurant_guid"], audit["active_toast_guid"])]
        related = [row for row in by_restaurant[toast["restaurant_guid"]]
                   if row["guid"] != toast["guid"] and match_basis(toast, row)]
        other_active = sorted(row["guid"] for row in related if row["status"] == "Active")
        candidates = {}
        for employee_id, row in by_pos.get(uuid_key(toast["guid"]), {}).items():
            candidates[(employee_id, row["posEmployeeId"])] = (row, "exact_active_guid", True)
        # When the active GUID is missing, locate records using historical Toast
        # GUIDs before falling back to name-only suggestions across R365.
        if not candidates:
            for historical in related:
                if historical["status"] != "Archived":
                    continue
                basis = match_basis(toast, historical)
                for employee_id, row in by_pos.get(uuid_key(historical["guid"]), {}).items():
                    corroborated = (basis != "name_only" and same_name(toast, historical)
                                    and r365_name_matches(toast, row))
                    key = (employee_id, row["posEmployeeId"])
                    candidates[key] = (row, "archived_guid_" + basis, corroborated)
            if not candidates:
                for row in r365_rows:
                    if r365_name_matches(toast, row):
                        employee_id = uuid_key(row.get("employeeId"))
                        if employee_id:
                            candidates[(employee_id, row.get("posEmployeeId") or "")] = (row, "r365_name_only", False)
        if not candidates:
            candidates[("", "")] = ({}, "no_candidate", False)
        for (employee_id, pos_id), (candidate, basis, corroborated) in sorted(candidates.items()):
            if other_active:
                action = "verify_multiple_active_toast_records"
            elif basis == "exact_active_guid":
                action = "review_r365_inactive_status" if candidate.get("inactive") is True else "verify_r365_status"
            elif basis == "no_candidate":
                action = "locate_r365_employee"
            elif len(candidates) > 1 or not corroborated:
                action = "verify_identity_and_primary_pos_id"
            else:
                action = "review_primary_pos_id_and_employee_status"
            exceptions.append({
                **audit, "candidate_r365_employee_id": employee_id,
                "candidate_r365_first_name": candidate.get("firstName"),
                "candidate_r365_last_name": candidate.get("lastName"),
                "candidate_r365_inactive": candidate.get("inactive"),
                "candidate_current_pos_id": pos_id,
                "candidate_r365_primary_location": (candidate.get("primaryLocation") or {}).get("name"),
                "candidate_match_basis": basis, "identity_corroborated": corroborated,
                "other_active_toast_guids": ";".join(other_active), "review_action": action,
            })
    return exceptions


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("output/toast_employee_duplicates/r365_review"))
    parser.add_argument("--active-only", action="store_true",
                        help="Write only the active Toast employee report, including linked R365 locations.")
    parser.add_argument("--r365-modified-start", type=date.fromisoformat, default=date(1900, 1, 1))
    parser.add_argument("--r365-modified-end", type=date.fromisoformat, default=date.today())
    args = parser.parse_args(argv)
    if args.r365_modified_start > args.r365_modified_end:
        parser.error("R365 modified start must not follow end")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        locations = get_configured_restaurants()
        toast_rows = []
        if locations:
            toast = ToastClient(load_locations=False, credential_profile="labor")
            for location in {str(row["toast_guid"]): row for row in locations}.values():
                rows = employee_rows(fetch_employees(toast, str(location["toast_guid"])), location)
                toast_rows.extend(rows)
                logging.info("Toast restaurant %s: %d employees", location["toast_guid"], len(rows))
        r365 = R365Client()
        r365_locations = get_locations(r365)
        location_ids = [row["id"] for row in r365_locations]
        if not location_ids:
            raise ValueError("No R365 locations available for a complete review")
        r365_rows = get_employees(r365, location_ids, args.r365_modified_start.isoformat(),
                                 args.r365_modified_end.isoformat())
        logging.info("R365: %d employee/POS records; modified %s through %s", len(r365_rows),
                     args.r365_modified_start, args.r365_modified_end)
        pos_links = fetch_pos_employee_links()
        logging.info("R365: %d location-specific POS employee links", len(pos_links))
        employee_emails = fetch_employee_emails()
        active_status = build_active_status_review(toast_rows, r365_rows, pos_links,
                                                  {row["id"]: row["name"] for row in r365_locations},
                                                  employee_emails)
        if args.active_only:
            args.output_dir.mkdir(parents=True, exist_ok=True)
            report = active_employee_report(active_status)
            write_csv(args.output_dir / "active_employees_r365.csv", ACTIVE_EMPLOYEE_COLUMNS, report)
            print_non_active_employees(report)
            non_active_count = sum(row["active_state_in_r365"] != "Active" for row in report)
            logging.info("Wrote %d active Toast employees to %s; %d non-active in R365",
                         len(report), args.output_dir / "active_employees_r365.csv", non_active_count)
            return 0
        review = build_review(toast_rows, r365_rows)
        exceptions = build_active_exceptions(toast_rows, r365_rows, active_status)
        inactive = [row for row in active_status if row["mapping_status"] == "inactive_in_r365"]
        missing = [row for row in active_status if row["mapping_status"] == "no_r365_pos_match"]
        corrections = [row for row in review if row["review_status"] == "correction_candidate"]
        manual = [row for row in review if row["active_candidate_count"] > 0
                  and row["review_status"].startswith("manual_review_")]
        args.output_dir.mkdir(parents=True, exist_ok=True)
        write_csv(args.output_dir / "active_employees_r365.csv", ACTIVE_EMPLOYEE_COLUMNS, active_employee_report(active_status))
        write_csv(args.output_dir / "toast_employees.csv", EMPLOYEE_COLUMNS, toast_rows)
        write_csv(args.output_dir / "r365_pos_id_review.csv", REVIEW_COLUMNS, review)
        write_csv(args.output_dir / "r365_correction_candidates.csv", REVIEW_COLUMNS, corrections)
        write_csv(args.output_dir / "r365_manual_review.csv", REVIEW_COLUMNS, manual)
        write_csv(args.output_dir / "active_toast_r365_status.csv", ACTIVE_STATUS_COLUMNS, active_status)
        write_csv(args.output_dir / "active_toast_inactive_r365.csv", ACTIVE_STATUS_COLUMNS, inactive)
        write_csv(args.output_dir / "active_toast_missing_r365.csv", ACTIVE_STATUS_COLUMNS, missing)
        write_csv(args.output_dir / "active_employee_exceptions.csv", EXCEPTION_COLUMNS, exceptions)
        print_non_active_employees(active_employee_report(active_status))
        logging.info("%d archived Toast/R365 matches; %d correction candidates (%d distinct R365 employees); reports: %s",
                     len(review), len(corrections), len({row["r365_employee_id"] for row in corrections}), args.output_dir)
        logging.info("%d additional archived/active matches require manual review", len(manual))
        logging.info("%d active Toast records: %d inactive in R365, %d without exact R365 POS match, %d with an active R365 match",
                     len(active_status), len(inactive), len(missing),
                     sum(row["has_active_r365_match"] for row in active_status))
        logging.info("%d active Toast records lack a confirmed active R365 match; %d candidate rows in active_employee_exceptions.csv",
                     len({(row["toast_restaurant_guid"], row["active_toast_guid"]) for row in exceptions}), len(exceptions))
        return 0
    except ToastLaborConfigurationError:
        logging.error(
            "Employee reconciliation failed: Toast Labor credentials are missing. "
            "Set LABOR_CLIENT_ID and LABOR_CLIENT_SECRET in /etc/datamart-scripts/datamart_config.json; "
            "reports not completed"
        )
        return 1
    except Exception as exc:
        status = exc.response.status_code if isinstance(exc, requests.HTTPError) and exc.response is not None else "unavailable"
        logging.error("Employee reconciliation failed (%s, HTTP %s); reports not completed", type(exc).__name__, status)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
