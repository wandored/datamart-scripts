"""Synthetic cross-system employee mapping cases; no live API calls."""

from pathlib import Path
from contextlib import redirect_stdout
import csv
import io
import tempfile
import unittest
from unittest.mock import patch
from uuid import UUID

from db_utils.config import Config
from src.toast_employee_duplicates import employee_rows
from src import toast_r365_employee_review as review


def guid(value):
    return str(UUID(int=value))


def toast(guid_number, deleted, **fields):
    return {"guid": guid(guid_number), "externalEmployeeId": "00042",
            "firstName": "Alex", "lastName": "Example", "deleted": deleted,
            "email": "active@example.invalid" if not deleted else "placeholder@example.com", **fields}


def rows(*records, restaurant="test"):
    return employee_rows(records, {"toast_guid": restaurant, "name": restaurant})


def r365(pos=1, employee=100, **fields):
    return {"employeeId": guid(employee), "posEmployeeId": guid(pos),
            "firstName": "Alex", "lastName": "Example", "inactive": True,
            "primaryLocation": {"name": "Test"}, **fields}


class EmployeeReviewTests(unittest.TestCase):
    def test_report_email_comes_from_r365_employee_matched_by_secondary_guid(self):
        employees = rows(toast(2, False, email="toast@example.invalid"))
        audit = review.build_active_status_review(
            employees, [r365()], [{"posid": guid(2), "employee_id": guid(100)}],
            employee_emails={guid(100): "r365@example.invalid"})
        self.assertEqual(review.active_employee_report(audit)[0]["email"], "r365@example.invalid")

    def test_no_r365_email_does_not_fall_back_to_toast(self):
        for mappings in ([], [r365()]):
            with self.subTest(mappings=mappings):
                audit = review.build_active_status_review(rows(toast(1, False)), mappings)
                self.assertEqual(review.active_employee_report(audit)[0]["email"], "")

    def test_email_domain_exclusions_still_use_toast_email(self):
        audit = review.build_active_status_review(
            rows(toast(1, False, email="internal@CENTRAARCHY.com ")),
            [r365()], employee_emails={guid(100): "personal@example.invalid"})
        self.assertEqual(review.active_employee_report(audit), [])

    def test_multiple_matched_r365_employee_emails_are_preserved(self):
        audit = review.build_active_status_review(
            rows(toast(1, False)), [r365(), r365(employee=101)],
            employee_emails={guid(100): "one@example.invalid", guid(101): "two@example.invalid"})
        self.assertEqual(review.active_employee_report(audit)[0]["email"], "one@example.invalid; two@example.invalid")

    @patch.object(review, "R365ODataClient")
    def test_email_fetch_uses_only_employee_id_and_email(self, client):
        client.return_value.get_all.return_value = [{"employeeId": guid(100), "email": " r365@example.invalid "}]
        self.assertEqual(review.fetch_employee_emails(), {guid(100): "r365@example.invalid"})
        client.return_value.get_all.assert_called_once_with("Employee", params={"$select": "employeeId,email"})

    def test_stdout_includes_only_rows_whose_r365_state_is_not_active(self):
        employees = rows(toast(1, False), toast(2, False), toast(3, False))
        mappings = [r365(inactive=False), r365(pos=2, employee=101)]
        report = review.active_employee_report(review.build_active_status_review(employees, mappings))
        output = io.StringIO()
        with redirect_stdout(output):
            review.print_non_active_employees(report)
        reader = csv.DictReader(io.StringIO(output.getvalue()))
        result = list(reader)
        self.assertEqual(reader.fieldnames, list(review.ACTIVE_EMPLOYEE_COLUMNS))
        self.assertEqual([row["active_toast_guid"] for row in result], [guid(2), guid(3)])
        self.assertEqual([row["active_state_in_r365"] for row in result], ["Inactive", "No matching GUID"])

    def test_secondary_pos_guid_matches_active_employee_and_lists_other_location(self):
        employees = rows(toast(2, False), restaurant="Carolina Roadhouse")
        mappings = [r365(inactive=False, primaryLocation={"id": guid(501), "name": "CD-CHARLESTON"})]
        links = [
            {"posid": guid(2), "employee_id": guid(100), "location_id": guid(500)},
            {"posid": guid(1), "employee_id": guid(100), "location_id": guid(501)},
        ]
        result = review.build_active_status_review(employees, mappings, links,
                                                   {guid(500): "CAROLINA ROADHOUSE", guid(501): "CD-CHARLESTON"})
        self.assertEqual(result[0]["mapping_status"], "active_in_r365")
        self.assertEqual(result[0]["additional_locations"], "CD-CHARLESTON")
        report = review.active_employee_report(result)
        self.assertEqual(report[0]["active_state_in_r365"], "Active")
        self.assertEqual(report[0]["additional_locations"], "CD-CHARLESTON")

    def test_secondary_pos_guid_inherits_inactive_employee_status(self):
        result = review.build_active_status_review(rows(toast(2, False)), [r365()],
                                                   [{"posid": guid(2), "employee_id": guid(100)}])
        self.assertEqual(result[0]["mapping_status"], "inactive_in_r365")

    def test_pos_mapping_row_id_is_not_the_toast_guid(self):
        result = review.build_active_status_review(rows(toast(2, False)), [r365()],
                                                   [{"posEmployeeId": guid(2), "posid": "legacy",
                                                     "employee_id": guid(100)}])
        self.assertEqual(result[0]["mapping_status"], "no_r365_pos_match")

    def test_link_to_employee_outside_rest_scope_is_unknown(self):
        result = review.build_active_status_review(rows(toast(2, False)), [],
                                                   [{"posid": guid(2), "employee_id": guid(100)}])
        self.assertEqual(result[0]["mapping_status"], "unknown_r365_status")
        self.assertFalse(result[0]["has_active_r365_match"])

    def test_additional_locations_include_rest_other_locations_without_duplicates(self):
        mapping = r365(inactive=False, primaryLocation={"id": guid(500), "name": "Test"},
                       otherLocations=[{"id": guid(501), "name": "Other"}, {"id": guid(501), "name": "Other"}])
        result = review.build_active_status_review(rows(toast(1, False), restaurant="Test"), [mapping])
        self.assertEqual(result[0]["additional_locations"], "Other")

    def test_same_name_and_additional_location_without_guid_link_do_not_match(self):
        mapping = r365(inactive=False, otherLocations=[{"id": guid(501), "name": "Other"}])
        result = review.build_active_status_review(rows(toast(2, False), restaurant="Other"), [mapping])
        self.assertEqual(result[0]["mapping_status"], "no_r365_pos_match")

    def test_simple_report_includes_all_active_toast_and_distinguishes_unmatched(self):
        employees = rows(toast(1, False), toast(2, False), toast(3, False), toast(4, True))
        mappings = [r365(inactive=False), r365(pos=2, employee=101)]
        report = review.active_employee_report(review.build_active_status_review(employees, mappings))
        self.assertEqual(len(report), 3)
        self.assertEqual(list(report[0]), list(review.ACTIVE_EMPLOYEE_COLUMNS))
        self.assertEqual([row["active_state_in_r365"] for row in report],
                         ["Active", "Inactive", "No matching GUID"])

    def test_merged_history_is_not_an_exception_when_active_guid_is_active(self):
        employees = rows(toast(1, True), toast(2, False))
        mappings = [r365(), r365(pos=2, employee=101, inactive=False)]
        audit = review.build_active_status_review(employees, mappings)
        self.assertEqual(review.build_active_exceptions(employees, mappings, audit), [])

    def test_exception_locates_r365_employee_using_archived_toast_guid(self):
        employees = rows(toast(1, True), toast(2, False))
        mappings = [r365()]
        audit = review.build_active_status_review(employees, mappings)
        result = review.build_active_exceptions(employees, mappings, audit)
        self.assertEqual(result[0]["candidate_current_pos_id"], guid(1))
        self.assertEqual(result[0]["active_toast_guid"], guid(2))
        self.assertEqual(result[0]["candidate_match_basis"], "archived_guid_externalEmployeeId")
        self.assertTrue(result[0]["identity_corroborated"])
        self.assertEqual(result[0]["review_action"], "review_primary_pos_id_and_employee_status")

    def test_direct_inactive_match_needs_status_review(self):
        employees = rows(toast(1, False))
        mappings = [r365()]
        result = review.build_active_exceptions(employees, mappings,
                                               review.build_active_status_review(employees, mappings))
        self.assertEqual(result[0]["review_action"], "review_r365_inactive_status")
        self.assertEqual(result[0]["candidate_match_basis"], "exact_active_guid")

    def test_name_only_r365_match_is_unconfirmed(self):
        employees = rows(toast(2, False))
        mappings = [r365()]
        result = review.build_active_exceptions(employees, mappings,
                                               review.build_active_status_review(employees, mappings))
        self.assertEqual(result[0]["candidate_match_basis"], "r365_name_only")
        self.assertFalse(result[0]["identity_corroborated"])
        self.assertEqual(result[0]["review_action"], "verify_identity_and_primary_pos_id")

    def test_no_r365_identity_match_is_unresolved(self):
        employees = rows(toast(2, False))
        result = review.build_active_exceptions(employees, [], review.build_active_status_review(employees, []))
        self.assertEqual(result[0]["review_action"], "locate_r365_employee")
        self.assertFalse(result[0]["candidate_r365_employee_id"])

    def test_two_active_toast_identities_require_manual_review(self):
        employees = rows(toast(1, True), toast(2, False), toast(3, False))
        mappings = [r365()]
        result = review.build_active_exceptions(employees, mappings,
                                               review.build_active_status_review(employees, mappings))
        self.assertTrue(all(row["review_action"] == "verify_multiple_active_toast_records" for row in result))

    def test_active_toast_with_inactive_r365_mapping_is_reported(self):
        result = review.build_active_status_review(rows(toast(1, False), toast(2, True)), [r365()])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["mapping_status"], "inactive_in_r365")
        self.assertEqual(result[0]["inactive_r365_employee_ids"], guid(100))
        self.assertFalse(result[0]["has_active_r365_match"])

    def test_active_r365_mapping_and_missing_mapping_are_distinguished(self):
        result = review.build_active_status_review(rows(toast(1, False), toast(2, False)), [r365(inactive=False)])
        self.assertEqual(result[0]["mapping_status"], "active_in_r365")
        self.assertTrue(result[0]["has_active_r365_match"])
        self.assertEqual(result[1]["mapping_status"], "no_r365_pos_match")
        self.assertFalse(result[1]["r365_employee_ids"])

    def test_mixed_status_mappings_preserve_both_employee_ids(self):
        result = review.build_active_status_review(rows(toast(1, False)),
                                                  [r365(inactive=False), r365(employee=101)])
        self.assertEqual(result[0]["mapping_status"], "mixed_active_and_inactive_r365_mappings")
        self.assertTrue(result[0]["has_active_r365_match"])
        self.assertEqual(result[0]["active_r365_employee_ids"], guid(100))
        self.assertEqual(result[0]["inactive_r365_employee_ids"], guid(101))

    def test_unknown_r365_status_does_not_mean_active_or_inactive(self):
        for value in (None, "false", 0, 1):
            with self.subTest(value=value):
                result = review.build_active_status_review(rows(toast(1, False)), [r365(inactive=value)])
                self.assertEqual(result[0]["mapping_status"], "unknown_r365_status")
                self.assertFalse(result[0]["has_active_r365_match"])

    def test_status_audit_matches_exact_guid_instead_of_shared_name(self):
        result = review.build_active_status_review(rows(toast(2, False)), [r365(inactive=False)])
        self.assertEqual(result[0]["mapping_status"], "no_r365_pos_match")

    def test_archived_guid_matches_r365_and_preserves_external_id(self):
        result = review.build_review(rows(toast(1, True), toast(2, False)), [r365()])
        self.assertEqual(len(result), 1)
        row = result[0]
        self.assertEqual(row["review_status"], "correction_candidate")
        self.assertEqual(row["current_pos_employee_id"], guid(1))
        self.assertEqual(row["proposed_active_toast_guid"], guid(2))
        self.assertEqual(row["active_external_employee_id"], "00042")
        self.assertEqual(row["match_basis"], "externalEmployeeId")

    def test_inactive_name_suffix_is_corroborated_without_changing_export(self):
        result = review.build_review(rows(toast(1, True), toast(2, False)),
                                     [r365(lastName="Example - Inactive")])
        self.assertEqual(result[0]["review_status"], "correction_candidate")
        self.assertEqual(result[0]["r365_last_name"], "Example - Inactive")

    def test_shared_email_with_different_external_ids(self):
        result = review.build_review(rows(toast(1, True, email="active@example.invalid"),
                                         toast(2, False, externalEmployeeId="other")), [r365()])
        self.assertEqual(result[0]["match_basis"], "email")
        self.assertEqual(result[0]["review_status"], "correction_candidate")

    def test_name_only_requires_review(self):
        result = review.build_review(rows(toast(1, True), toast(2, False, externalEmployeeId="other")), [r365()])
        self.assertEqual(result[0]["review_status"], "manual_review_name_only")
        self.assertFalse(result[0]["proposed_active_toast_guid"])

    def test_no_cross_restaurant_pairing(self):
        result = review.build_review(rows(toast(1, True)) + rows(toast(2, False), restaurant="other"), [r365()])
        self.assertEqual(result[0]["review_status"], "manual_review_no_active_match")

    def test_unknown_and_multiple_active_records_never_get_proposals(self):
        for extra, reason in ((toast(3, False), "multiple_active_matches"),
                              (toast(3, None), "unknown_toast_status")):
            with self.subTest(reason=reason):
                result = review.build_review(rows(toast(1, True), toast(2, False), extra), [r365()])
                self.assertEqual(result[0]["review_status"], "manual_review_" + reason)
                self.assertFalse(result[0]["proposed_active_toast_guid"])

    def test_already_linked_active_guid_and_other_owner_are_distinguished(self):
        for owner, expected in ((100, "already_linked_to_active_guid"),
                                (101, "manual_review_active_guid_on_other_r365_employee")):
            with self.subTest(owner=owner):
                result = review.build_review(rows(toast(1, True), toast(2, False)),
                                             [r365(), r365(pos=2, employee=owner)])
                self.assertEqual(result[0]["review_status"], expected)
                self.assertFalse(result[0]["proposed_active_toast_guid"])

    def test_shared_external_id_with_different_name_requires_review(self):
        result = review.build_review(rows(toast(1, True), toast(2, False, lastName="Other")), [r365()])
        self.assertEqual(result[0]["review_status"], "manual_review_toast_name_mismatch")

    def test_multiple_r365_owners_of_archived_id_require_review(self):
        result = review.build_review(rows(toast(1, True), toast(2, False)), [r365(), r365(employee=101)])
        self.assertTrue(all(r["review_status"] == "manual_review_archived_guid_on_multiple_r365_employees" for r in result))

    def test_proposed_active_guid_cannot_be_assigned_to_two_r365_employees(self):
        result = review.build_review(rows(toast(1, True), toast(2, False), toast(3, True)),
                                     [r365(), r365(pos=3, employee=101)])
        self.assertTrue(all(r["review_status"] == "manual_review_multiple_r365_employees_for_active_guid" for r in result))
        self.assertFalse(any(r["proposed_active_toast_guid"] for r in result))

    def test_repeated_api_records_do_not_duplicate_suggestions(self):
        result = review.build_review(rows(toast(1, True), toast(2, False)), [r365(), r365()])
        self.assertEqual(len(result), 1)

    def test_conflicting_api_records_fail(self):
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            review.build_review(rows(toast(1, True)), [r365(), r365(inactive=False)])

    def test_uuid_normalization_and_non_uuid_pos_ids(self):
        result = review.build_review(rows(toast(1, True), toast(2, False)),
                                     [r365(posEmployeeId="{" + guid(1).upper() + "}"), r365(posEmployeeId="legacy")])
        self.assertEqual(len(result), 1)

    @patch.object(review, "get_configured_restaurants", return_value=[{"toast_guid": "test", "name": "test"}])
    @patch.object(review, "ToastClient")
    @patch.object(review, "fetch_employees", return_value=[toast(1, True), toast(2, False)])
    @patch.object(review, "R365Client")
    @patch.object(review, "get_locations", return_value=[{"id": guid(1000), "name": "Test"}])
    @patch.object(review, "get_employees", return_value=[r365()])
    @patch.object(review, "fetch_pos_employee_links", return_value=[])
    @patch.object(review, "fetch_employee_emails", return_value={})
    def test_command_writes_review_without_database_writes(self, emails, links, employees, locations, rclient, fetch, tclient, configured):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(review.main(["--output-dir", directory]), 0)
            self.assertTrue((Path(directory) / "r365_correction_candidates.csv").exists())
            self.assertTrue((Path(directory) / "r365_manual_review.csv").exists())
            self.assertTrue((Path(directory) / "active_toast_inactive_r365.csv").exists())
            self.assertTrue((Path(directory) / "active_toast_missing_r365.csv").exists())
            self.assertTrue((Path(directory) / "active_employee_exceptions.csv").exists())
        self.assertEqual(employees.call_args.args[2], "1900-01-01")
        rclient.return_value.request.assert_not_called()

    @patch.object(review, "get_configured_restaurants", return_value=[{"toast_guid": "test", "name": "test"}])
    @patch.object(review.ToastClient, "generate_access_token")
    @patch.object(review, "R365Client")
    def test_missing_labor_credentials_are_actionable_without_exposing_values(self, rclient, authenticate, locations):
        for client_id, secret in ((None, None), ("private-client-id", None),
                                  (None, "private-client-secret")):
            with self.subTest(client_id_missing=not client_id, secret_missing=not secret):
                with (patch.object(Config, "TOAST_LBR_ID", client_id),
                      patch.object(Config, "TOAST_LBR_SECRET", secret),
                      tempfile.TemporaryDirectory() as directory,
                      self.assertLogs(level="ERROR") as logs):
                    self.assertEqual(review.main(["--output-dir", directory]), 1)
                    self.assertFalse(list(Path(directory).iterdir()))
                message = " ".join(logs.output)
                self.assertIn("LABOR_CLIENT_ID and LABOR_CLIENT_SECRET", message)
                self.assertIn("/etc/datamart-scripts/datamart_config.json", message)
                self.assertNotIn("private-client-id", message)
                self.assertNotIn("private-client-secret", message)
                self.assertNotIn("HTTP unavailable", message)
        authenticate.assert_not_called()
        rclient.assert_not_called()

    @patch.object(review, "get_configured_restaurants", side_effect=RuntimeError("private data"))
    def test_failure_does_not_create_partial_reports_or_expose_details(self, locations):
        with tempfile.TemporaryDirectory() as directory, self.assertLogs(level="ERROR") as logs:
            self.assertEqual(review.main(["--output-dir", directory]), 1)
            self.assertFalse(list(Path(directory).iterdir()))
        self.assertNotIn("private data", " ".join(logs.output))
