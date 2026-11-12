"""Employee reconciliation uses synthetic records and never contacts live APIs."""

import csv
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import requests

from src import toast_employee_duplicates as report


LOCATION = {"toast_guid": "00000000-0000-0000-0000-000000000001", "name": "Test"}


def employee(guid="active", external_id="00042", deleted=False, **fields):
    return {"guid": guid, "externalEmployeeId": external_id, "deleted": deleted,
            "email": "person@example.invalid", **fields}


def rows(*employees):
    return report.employee_rows(employees, LOCATION)


class DuplicateReportTests(unittest.TestCase):
    def test_archived_duplicate_keeps_ids_and_marks_active_primary(self):
        result = report.find_duplicates(rows(
            employee(email=" Person@Example.invalid ", passcode="never-export"),
            employee("archived", "00001", True, deletedDate="2026-01-01T00:00:00Z"),
        ))
        self.assertEqual(len(result), 2)
        self.assertEqual({r["status"] for r in result}, {"Active", "Archived"})
        for row in result:
            self.assertEqual(row["primary_candidate_externalEmployeeId"], "00042")
            self.assertEqual(row["review_reason"], "active_with_archived_duplicates")
            self.assertNotIn("passcode", row)
        self.assertEqual(sum(r["is_primary_candidate"] for r in result), 1)

    def test_same_external_id_and_blank_emails_are_not_duplicates(self):
        self.assertEqual(report.find_duplicates(rows(employee(), employee("other"))), [])
        self.assertEqual(report.find_duplicates(rows(
            employee(email=None), employee("other", "2", email=" "))), [])

    def test_unknown_status_never_becomes_primary(self):
        for value in (None, "false", 0, 1):
            with self.subTest(deleted=value):
                result = report.find_duplicates(rows(employee(deleted=value), employee("old", "2", True)))
                self.assertEqual(result[0]["review_reason"], "unknown_or_inconsistent_status")
                self.assertFalse(any(r["is_primary_candidate"] for r in result))

    def test_active_record_with_toast_placeholder_archive_date(self):
        active = employee(deletedDate="1970-01-01T00:00:00.000+0000")
        result = report.find_duplicates(rows(active, employee("old", "2", True)))
        self.assertEqual(rows(active)[0]["status"], "Active")
        self.assertEqual(sum(row["is_primary_candidate"] for row in result), 1)

    def test_ambiguous_groups_have_no_primary(self):
        cases = [
            ([employee(), employee("other", "2")], "multiple_active_records"),
            ([employee(deleted=True), employee("other", "2", True)], "no_active_record"),
            ([employee(), employee("old", "2", True), employee("missing", None, True)], "missing_external_employee_id"),
            ([employee(), employee("old", "00042", True), employee("older", "2", True)], "active_id_also_archived"),
        ]
        for employees, reason in cases:
            with self.subTest(reason=reason):
                result = report.find_duplicates(rows(*employees))
                self.assertEqual(result[0]["review_reason"], reason)
                self.assertFalse(any(r["primary_candidate_guid"] for r in result))

    def test_missing_ids_do_not_count_as_distinct_known_ids(self):
        self.assertEqual(report.find_duplicates(rows(employee(), employee("missing", None, True))), [])

    def test_cross_location_matching_is_explicit(self):
        records = rows(employee()) + report.employee_rows(
            [employee("old", "2", True)], {"toast_guid": "other-location", "name": "Other"})
        self.assertEqual(report.find_duplicates(records), [])
        self.assertEqual(len(report.find_duplicates(records, "company")), 2)

    def test_repeat_guid_is_deduplicated_but_conflicts_fail(self):
        self.assertEqual(len(rows(employee(), employee())), 1)
        with self.assertRaises(ValueError):
            rows(employee(), employee(external_id="2"))

    def test_multiple_archived_records_can_share_one_active_primary(self):
        result = report.find_duplicates(rows(employee(), employee("old", "2", True), employee("older", "3", True)))
        self.assertEqual(len(result), 3)
        self.assertTrue(all(r["primary_candidate_guid"] == "active" for r in result))

    def test_empty_result_still_writes_csv_headers(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "report.csv"
            report.write_csv(path, report.DUPLICATE_COLUMNS, [])
            with path.open(newline="") as handle:
                reader = csv.DictReader(handle)
                self.assertEqual(reader.fieldnames, list(report.DUPLICATE_COLUMNS))
                self.assertEqual(list(reader), [])


class ReportCommandTests(unittest.TestCase):
    @patch.object(report, "get_configured_restaurants")
    @patch.object(report, "ToastClient")
    @patch.object(report, "fetch_employees")
    def test_explicit_guid_bypasses_database_and_uses_shared_fetcher(self, fetch, client, locations):
        fetch.return_value = [employee(), employee("old", "2", True),
                              employee("unrelated", "3", email="other@example.invalid")]
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(report.main(["--restaurant-guid", LOCATION["toast_guid"], "--output-dir", directory,
                                          "--email", " PERSON@Example.invalid "]), 0)
            with (Path(directory) / "duplicate_emails.csv").open(newline="") as handle:
                result = list(csv.DictReader(handle))
            self.assertEqual(len(result), 2)
            self.assertEqual(result[0]["primary_candidate_externalEmployeeId"], "00042")
            with (Path(directory) / "employees.csv").open(newline="") as handle:
                self.assertEqual(len(list(csv.DictReader(handle))), 2)
        locations.assert_not_called()
        client.assert_called_once_with(load_locations=False, credential_profile="labor")
        fetch.assert_called_once_with(client.return_value, LOCATION["toast_guid"])

    @patch.object(report, "get_configured_restaurants", return_value=[LOCATION, {**LOCATION, "toast_guid": "second"}])
    @patch.object(report, "ToastClient")
    @patch.object(report, "fetch_employees", side_effect=[[employee()], RuntimeError("private response")])
    def test_failed_location_does_not_write_partial_reports(self, fetch, client, locations):
        with tempfile.TemporaryDirectory() as directory, self.assertLogs(level="ERROR") as logs:
            self.assertEqual(report.main(["--output-dir", directory]), 1)
            self.assertEqual(list(Path(directory).iterdir()), [])
        self.assertNotIn("private response", " ".join(logs.output))

    @patch.object(report, "get_configured_restaurants", return_value=[])
    @patch.object(report, "ToastClient")
    def test_no_locations_does_not_authenticate(self, client, locations):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(report.main(["--output-dir", directory]), 0)
        client.assert_not_called()

    @patch.object(report, "ToastClient")
    @patch.object(report, "fetch_employees")
    def test_forbidden_logs_safe_http_status(self, fetch, client):
        response = requests.Response()
        response.status_code = 403
        fetch.side_effect = requests.HTTPError("private response", response=response)
        with tempfile.TemporaryDirectory() as directory, self.assertLogs(level="ERROR") as logs:
            self.assertEqual(report.main(["--restaurant-guid", LOCATION["toast_guid"],
                                          "--output-dir", directory]), 1)
        self.assertIn("HTTP 403", " ".join(logs.output))
        self.assertNotIn("private response", " ".join(logs.output))


if __name__ == "__main__":
    unittest.main()
