# Toast employee duplicate review

Run the standalone report from the repository root:

```sh
.venv/bin/python -m src.toast_employee_duplicates
```

The script reads the configured restaurant GUIDs and names from `core.restaurants`,
then retrieves the full employee list for each location using the existing Toast
authentication and Labor GET client. It does not write to PostgreSQL, Toast, or
R365. It uses `LABOR_CLIENT_ID` and `LABOR_CLIENT_SECRET` from the existing
`/etc/datamart-scripts/datamart_config.json` secrets file, with a separate labor
token cache alongside the normal Toast token cache.
The labor client requires the
[`labor.employees:read` scope](https://doc.toasttab.com/doc/devguide/apiScopes.html);
`labor:read` alone excludes employee information. HTTP 403 can mean the client
lacks this scope or is not authorized for the restaurant GUID.

To scan one restaurant without a database lookup, supply its Toast GUID:

```sh
.venv/bin/python -m src.toast_employee_duplicates --restaurant-guid YOUR-RESTAURANT-GUID
```

Repeat `--restaurant-guid` for multiple locations. The default comparison is
within each restaurant. To also find emails attached to different external IDs
across the selected locations:

```sh
.venv/bin/python -m src.toast_employee_duplicates --scope company
```

Use `--email person@example.com` to export only that email's records in both
reports. Filtering is local because Get employees has no email query filter;
the script still retrieves each selected restaurant's full list.

Cross-location matches need particular care: employees can legitimately work at
multiple restaurants. A report candidate is a suggestion for manual review, not
an instruction to merge records in R365.

## API and status fields

[Get employees](https://doc.toasttab.com/openapi/labor/operation/employeesGet/)
uses `GET /labor/v1/employees` with a `Toast-Restaurant-External-ID` header.
Omitting the optional `employeeIds` filter requests every employee for that
restaurant. This endpoint documents no pagination or `includeArchived` parameter.

Toast calls the archive flag `deleted`:

- `true`: Archived.
- `false`: Active (unarchived; this does not distinguish invited/expired accounts).
- Missing, null, or nonboolean: Unknown.

`deletedDate` records the archive timestamp for archived records. Toast's
[employee retrieval example](https://doc.toasttab.com/doc/devguide/api_get_all_employees.html)
uses `1970-01-01T00:00:00.000+0000` as the placeholder on active records;
status therefore follows the `deleted` boolean, rather than presence of a date.
See Toast's
[archiving guide](https://doc.toasttab.com/doc/devguide/apiArchivingAnEmployee.html).

## Reports

Files are written under `output/toast_employee_duplicates/` (Git ignored), or the
directory selected with `--output-dir`:

- `employees.csv`: all retrieved records, including missing-email and missing-ID
  records, their status, Toast GUID, `v2EmployeeGuid`, `externalEmployeeId`, names,
  email, and modification/archive dates. Passcodes and unrelated fields are excluded.
- `duplicate_emails.csv`: one row per employee in a matching group, with group
  counts, review reason, and any suggested primary record's GUID and external ID.

Emails are trimmed and compared without case sensitivity. Blank emails are
excluded from matching. Groups must have at least two distinct, nonblank
`externalEmployeeId` values; missing IDs do not count as another identity. Their
original string values, including leading zeroes, are preserved. Import these
columns as text when opening the CSV in a spreadsheet.

Only groups with exactly one active record, at least one archived record, no
unknown statuses or missing external IDs, and no archived record sharing the
active external ID get a `primary_candidate_guid` and
`primary_candidate_externalEmployeeId`. `is_primary_candidate` identifies the
active row. Other groups remain in the report with an explanatory `review_reason`.
Multiple active records are left for manual review, including company comparisons
where the active employee appears at multiple locations.

Every restaurant must be fetched successfully before either CSV is written. An
API or validation failure exits with status 1. Earlier reports are not deleted on
failure; check the exit status and file timestamps before using an existing report.
Successful runs replace the two CSVs, including header-only files when no records
match. Console output reports counts without printing employee details. The
files contain personal employee data and should stay in your normal private
working storage.

## R365 POS ID correction review

This report requires `LABOR_CLIENT_ID` and `LABOR_CLIENT_SECRET` in the local
`/etc/datamart-scripts/datamart_config.json`. The default Toast credentials are not used for Labor
requests. If either Labor setting is missing, the command stops before Toast
authentication and identifies the required settings without printing their values.

For the active Toast employee report, run:

```sh
.venv/bin/python -m src.toast_r365_employee_review --active-only
```

The script also prints CSV rows whose `active_state_in_r365` is not `Active` to
standard output, using the same columns and email-domain exclusions as the full
report. If none need review, only the CSV header is printed. Progress logging
continues on standard error. This applies to both the full and `--active-only` runs.

`output/toast_employee_duplicates/r365_review/active_employees_r365.csv` contains
Toast restaurant, active Toast GUID, first name, last name, email, active state
in R365, and `additional_locations`.
The displayed `email` is from R365's OData `Employee` dataset, joined by the
matched R365 employee ID. Unmatched employees and missing R365 emails remain
blank; Toast email is never substituted. When multiple R365 employees match,
their distinct emails are separated with semicolons. The detailed audit retains
`toast_email` separately for traceability.
Matching uses the exact Toast GUID against R365 `posEmployeeId` **or** the
location-specific `posid` in the OData `POSEmployee` dataset. These links join
through `employee_id` to REST `employeeId`, which supplies the inactive flag.
`POSEmployee.posEmployeeId` is the mapping row's ID, not the Toast GUID.
See the [R365 OData documentation](https://docs.restaurant365.com/docs/restaurant365-odata-connector).

This supports employees transferred between restaurants whose secondary POS GUID
is linked to their merged R365 employee. R365's `otherLocations` can be empty
despite those links. Additional locations therefore combine POS links, the R365
primary location, and `otherLocations`, excluding the current row's location.
They can include historical locations. Unrecognized location IDs are shown as
GUIDs rather than silently omitted. A link whose employee is outside the REST
response scope is marked Unknown, never assumed active. Name similarity or
location membership alone does not establish a GUID match.
Toast email addresses at `centraarchy.com` and `example.com` are excluded, ignoring
case and surrounding whitespace. Blank emails remain in the report.
The state is Active, Inactive, No matching GUID, Unknown, or Mixed active/inactive.
No matching GUID means that exact POS ID was not returned by R365, not that the
employee is necessarily inactive. This mode skips historical duplicate analysis.

Toast controls employee status. The primary audit starts with every active Toast
record and checks for its exact GUID as a primary or linked POS ID on an active R365 employee
(`inactive=false`). Archived records retained after merging are not themselves
exceptions when an active R365 record has the active Toast GUID.

Run the separate read-only reconciliation script to find R365 employees linked
to archived Toast GUIDs:

```sh
.venv/bin/python -m src.toast_r365_employee_review
```

This reads the configured Toast restaurants using the labor credentials, reads all
accessible R365 location IDs, and follows R365 employee API pagination. R365 uses
[`posEmployeeId`](https://docs.restaurant365.com/apidocs/public-v1-labor-employees)
for the POS identifier and `employeeId` for its own employee identifier. GUID
comparison ignores formatting differences. Non-GUID R365 POS identifiers do not
match Toast GUIDs.

The R365 endpoint requires a modification-date range; the report defaults to
1900-01-01 through today so old records are included. Override with
`--r365-modified-start YYYY-MM-DD` and `--r365-modified-end YYYY-MM-DD` if needed,
but a narrower range can miss an existing link or collision. Results cover only
locations accessible to the configured clients and records in the selected range.

For every archived Toast GUID found in R365, the script looks for active Toast
records **within the same Toast restaurant** using shared nonblank
`externalEmployeeId`, shared normalized email, or exact normalized first/last
name. This catches archived profiles whose email was changed to a placeholder.
Name-only matches require manual review. A suggested replacement requires one
active match, matching Toast names, a corroborating R365 name, and no unknown
matching Toast status or conflicting R365 mapping. For R365 employees marked
inactive, a trailing ` - Inactive` in their last name is ignored for the name
comparison; the exported name and inactive flag are preserved.

Active GUIDs already linked to another R365 employee, GUIDs proposed for multiple
R365 employees, and multiple active matches receive no proposed replacement.
Active GUIDs already linked to the same R365 employee are marked already linked.
R365 inactive status does not itself exclude an employee from review.

Files under `output/toast_employee_duplicates/r365_review/`:

- **`active_employee_exceptions.csv`**: the main employee-centered exception
  list. It contains active Toast employees lacking a confirmed active R365 match,
  with the required active Toast GUID, candidate R365 employee IDs, current POS
  IDs, inactive flags, and suggested review actions. Historical Toast GUIDs are
  traced within the same restaurant using external employee IDs, email, or names;
  R365 name matching is used only as a fallback. Name-only, mismatched-name, or
  multiple-candidate matches need identity verification. Multiple possibly related
  active Toast records are flagged, not automatically resolved. More than one
  candidate row can exist for one active Toast employee; unlocated employees get
  a row without a candidate. Correctly linked active employees are excluded.

- `r365_correction_candidates.csv`: the focused correction list, with R365
  employee ID, current archived POS ID, proposed active Toast GUID, names,
  locations, status, and matching evidence.
- `r365_manual_review.csv`: archived/active matches with ambiguity, conflicting
  R365 links, or insufficient identity evidence. No replacement is proposed.
- `r365_pos_id_review.csv`: all R365 links to archived Toast GUIDs, including
  cases with no active match and ambiguous/conflicting cases. Review status
  explains why a replacement was withheld; candidate GUIDs remain visible.
- `toast_employees.csv`: the allowlisted Toast inventory supporting the review.
- `active_toast_r365_status.csv`: every active Toast employee matched by exact
  GUID to R365 `posEmployeeId`, with active/inactive R365 employee IDs and status.
  R365 is considered active only when `inactive` is explicitly false. Unknown
  status and mixed active/inactive links are labeled separately. An active link
  to any returned R365 employee sets `has_active_r365_match` to true.
- `active_toast_inactive_r365.csv`: active Toast GUIDs whose matching R365
  employees are all explicitly inactive, with no active link.
- `active_toast_missing_r365.csv`: active Toast GUIDs with no exact R365 POS ID
  match. This does not prove the employee is absent from R365: a different POS
  ID, inaccessible location, or modified-date filter can prevent a match.

Use `--output-dir` to select a different output location. All API reads complete
before reports are written; failures exit with status 1 and may leave reports
from an earlier run in place. No database writes, R365 edits, status changes, or
merges are performed. These are manual correction candidates, not proof that two
employee records represent the same person or instructions to merge them.
